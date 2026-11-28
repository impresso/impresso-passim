"""Dask pipeline script to re-cluster monster drift clusters and refine passage alignments at scale.

Reads from the cluster-passage Parquet view produced by `compile_cluster_passages.py`
and writes refined cluster records to S3.

Usage:
    dask_orchestration_refinement.py --log-file=<lf> [--s3-bucket=<sb>] [--s3-view-input=<svi>] [--s3-output-dir=<sod>] [--bucket=<bkt>] [--max-gap-days=<mgd>] [--min-tokens=<mt>] [--n-workers=<nw>] [--verbose]

Options:
    --log-file=<lf>             Path to log file.
    --s3-bucket=<sb>            S3 bucket name. Defaults to `130-component-sandbox`.
    --s3-view-input=<svi>       Path prefix to cluster-passage Parquet view. Defaults to `textreuse/textreuse_passim_v1-0-0/tr_clusters_with_passages/`.
    --s3-output-dir=<sod>       Output directory prefix on S3. Defaults to `textreuse/textreuse_passim_v1-0-0/results/refined/`.
    --bucket=<bkt>              Optional single bucket number to process (e.g. 14).
    --max-gap-days=<mgd>        Maximum inactive temporal gap before splitting clusters into episodes [default: 45].
    --min-tokens=<mt>           Minimum contiguous matching tokens for Louvain community graph edges [default: 6].
    --n-workers=<nw>            Number of Dask local cluster workers [default: 8].
    --verbose                   Enable debug logging.
"""

import os
import json
import logging
import tempfile
from datetime import date
from typing import Dict, List, Any

import dask
from docopt import docopt

# Switch Cloud object store rejects default botocore >= 1.36 upload checksums
os.environ.setdefault("AWS_REQUEST_CHECKSUM_CALCULATION", "when_required")
os.environ.setdefault("AWS_RESPONSE_CHECKSUM_VALIDATION", "when_required")

import dask.bag as db
import dask.dataframe as dd
from dask.distributed import Client, LocalCluster, as_completed

from scripts.post_hoc_clustering import (
    recluster_monster_component,
    split_by_temporal_episodes,
    partition_by_lcs_communities,
)
from scripts.alignment_refinement import (
    align_two_phase_with_ocr,
    refine_cluster_passages_with_medoid,
)
from scripts.link_cross_episode_clusters import link_cross_episodes
from scripts.postprocess_textreuse_clusters import lexicaloverlap

logger = logging.getLogger(__name__)

# Fallback S3 storage options if impresso_essentials is unavailable
try:
    from impresso_essentials.io.s3 import IMPRESSO_STORAGEOPT
except ImportError:
    IMPRESSO_STORAGEOPT = {
        "anon": False,
        "key": os.environ.get("SE_ACCESS_KEY") or os.environ.get("AWS_ACCESS_KEY_ID", ""),
        "secret": os.environ.get("SE_SECRET_KEY") or os.environ.get("AWS_SECRET_ACCESS_KEY", ""),
        "client_kwargs": {
            "endpoint_url": os.environ.get("SE_HOST_URL") or os.environ.get("S3_ENDPOINT", "https://os.zhdk.cloud.switch.ch/")
        }
    }


def _recompute_cluster_metadata(passages: List[Dict[str, Any]]) -> Dict[str, Any]:
    """Recompute cluster-level metadata from a list of passage dicts."""
    dates = sorted(p["date"] for p in passages if p.get("date"))
    min_date = dates[0] if dates else None
    max_date = dates[-1] if dates else None
    time_delta = 0
    if min_date and max_date:
        try:
            time_delta = (date.fromisoformat(max_date[:10]) - date.fromisoformat(min_date[:10])).days
        except ValueError:
            time_delta = 0

    doc_ids = sorted({
        p.get("ci_id") or (p["id"].split("@")[0] if p.get("id") else "")
        for p in passages
        if p.get("ci_id") or p.get("id")
    })
    newspapers = sorted({
        p.get("newspaper") or (did.split("-")[0] if "-" in did else "")
        for p, did in ((p, p.get("ci_id") or (p["id"].split("@")[0] if p.get("id") else "")) for p in passages)
        if p.get("newspaper") or ("-" in did)
    })
    passage_ids = [p["id"] for p in passages if p.get("id")]
    texts = [p.get("text", "") for p in passages if p.get("text")]
    overlap = round(lexicaloverlap(texts), 4) if len(texts) >= 2 else 1.0

    return {
        "cluster_size": len(passages),
        "min_date": min_date,
        "max_date": max_date,
        "time_delta": time_delta,
        "doc_ids": doc_ids,
        "newspapers": newspapers,
        "passage_ids": passage_ids,
        "lexical_overlap": overlap,
    }


def process_cluster_record(
    cluster_record: Dict[str, Any],
    max_gap_days: int = 45,
    min_tokens: int = 6,
) -> List[Dict[str, Any]]:
    """Transform and refine a single cluster record using Dask map.

    - Slices temporal gaps (> max_gap_days) into distinct historical episodes.
    - Runs Louvain community detection on drift sub-networks.
    - Applies medoid LCS boundary refinement to each resulting sub-cluster.
    - Recomputes sub-cluster metadata (dates, time_delta, doc_ids, newspapers).
    - Links cross-episode sub-clusters and drops unlinked singletons.

    Returns:
        List of refined sub-cluster dictionaries ready for serialization.
    """
    cluster_id = cluster_record.get("id") or cluster_record.get("cluster_id")
    try:
        passages = cluster_record.get("passages", [])
        cluster_size = cluster_record.get("cluster_size", len(passages))
        time_delta = cluster_record.get("time_delta", cluster_record.get("cluster_time_delta", 0))

        # Fast path: tight, single-episode clusters need no re-clustering
        needs_split = (cluster_size > 100 or time_delta > max_gap_days)
        if not needs_split:
            # Still perform passage boundary refinement if passage text is embedded
            if passages and isinstance(passages[0], dict) and "text" in passages[0]:
                passages = refine_cluster_passages_with_medoid(passages)
                cluster_record["passages"] = passages
            cluster_record["id"] = cluster_id
            cluster_record["is_monster_drift"] = False
            cluster_record["subcluster_count"] = 1
            return [cluster_record]

        # Multi-episode / monster cluster path: re-cluster into episodes and Louvain communities
        subclusters_passages = recluster_monster_component(
            passages,
            max_gap_days=max_gap_days,
            min_tokens=min_tokens,
        )

        output_records = []
        for idx, sc_passages in enumerate(subclusters_passages):
            if sc_passages and isinstance(sc_passages[0], dict) and "text" in sc_passages[0]:
                sc_passages = refine_cluster_passages_with_medoid(sc_passages)

            sc = dict(cluster_record)
            sc["id"] = f"{cluster_id}-sub{idx+1}"
            sc["parent_cluster_id"] = cluster_id
            sc["parent_cluster_size"] = cluster_size
            sc["passages"] = sc_passages
            sc.update(_recompute_cluster_metadata(sc_passages))
            sc["is_monster_drift"] = True
            output_records.append(sc)

        linked = link_cross_episodes(output_records)
        # Drop unlinked singletons (noise/outliers with neither episodic partner nor diachronic link)
        return [
            rec for rec in linked
            if rec.get("cluster_size", len(rec.get("passages", []))) >= 2
            or rec.get("related_cluster_ids")
        ]

    except Exception as e:
        logger.error("Error processing cluster %s: %s", cluster_id, e)
        cluster_record["processing_error"] = str(e)
        return [cluster_record]


def _group_partition_to_clusters(df) -> List[Dict[str, Any]]:
    """Group a Parquet partition DataFrame of passages into cluster records."""
    if df.empty:
        return []
    records = []
    for cid, group in df.groupby("cluster_id", sort=False):
        passages = group.to_dict(orient="records")
        first = passages[0]
        records.append({
            "id": cid,
            "cluster_size": int(first.get("cluster_size") or len(passages)),
            "time_delta": int(first.get("cluster_time_delta") or 0),
            "passages": passages,
        })
    return records


def run_pipeline(
    s3_bucket: str,
    s3_view_input: str,
    s3_output_dir: str,
    max_gap_days: int = 45,
    min_tokens: int = 6,
    n_workers: int = 8,
    bucket: str = None,
):
    """Execute the distributed Dask orchestration pipeline on the cluster-passage view."""
    tmp_dir = (
        os.environ.get("DASK_TEMPORARY_DIRECTORY")
        or os.environ.get("TMPDIR")
        or tempfile.gettempdir()
    )
    os.makedirs(tmp_dir, exist_ok=True)
    dask.config.set({"temporary-directory": tmp_dir})
    cluster = LocalCluster(
        n_workers=n_workers,
        threads_per_worker=2,
        local_directory=tmp_dir,
    )
    client = Client(cluster)
    logger.info("Connected to Dask cluster dashboard at: %s", client.dashboard_link)

    base_passages = f"s3://{s3_bucket}/{s3_view_input.rstrip('/')}/passages"
    bucket_id = str(int(bucket)) if bucket is not None else None
    view_passages_path = f"{base_passages}/bucket={bucket_id}/" if bucket_id is not None else f"{base_passages}/"
    suffix = f"_b{bucket_id}" if bucket_id is not None else ""
    output_pattern = f"s3://{s3_bucket}/{s3_output_dir.rstrip('/')}/refined_clusters{suffix}-*.jsonl.bz2"

    logger.info("Stage 1/3: Reading cluster-passage view metadata from %s", view_passages_path)
    ddf = dd.read_parquet(view_passages_path, storage_options=IMPRESSO_STORAGEOPT)
    delayed_parts = ddf.to_delayed()
    logger.info("Stage 2/3: Building Dask task graph for %d Parquet partitions", len(delayed_parts))

    cluster_bags = db.from_delayed([
        dask.delayed(_group_partition_to_clusters)(part)
        for part in delayed_parts
    ])

    refined_clusters_bag = (
        cluster_bags
        .map(
            lambda c: process_cluster_record(
                c,
                max_gap_days=max_gap_days,
                min_tokens=min_tokens,
            )
        )
        .flatten()
    )

    logger.info("Stage 3/3: Computing and writing refined clusters to %s", output_pattern)
    delayed_writes = refined_clusters_bag.map(json.dumps).to_textfiles(
        output_pattern, storage_options=IMPRESSO_STORAGEOPT, compute=False
    )
    futures = client.compute(delayed_writes)
    total = len(futures)
    for idx, fut in enumerate(as_completed(futures), 1):
        fut.result()
        logger.info("Completed partition %d/%d", idx, total)

    logger.info("Pipeline completed successfully.")
    client.close()
    cluster.close()


def main():
    args = docopt(__doc__)
    log_file = args["--log-file"]
    logging.basicConfig(
        level=logging.DEBUG if args["--verbose"] else logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        handlers=[
            logging.FileHandler(log_file),
            logging.StreamHandler(),
        ],
    )
    for noisy in ("botocore", "aiobotocore", "s3fs", "urllib3"):
        logging.getLogger(noisy).setLevel(logging.WARNING)

    s3_bucket = args["--s3-bucket"] or "130-component-sandbox"
    s3_view_input = args["--s3-view-input"] or "textreuse/textreuse_passim_v1-0-0/tr_clusters_with_passages/"
    s3_output_dir = args["--s3-output-dir"] or "textreuse/textreuse_passim_v1-0-0/results/refined/"
    bucket = args["--bucket"]
    max_gap_days = int(args["--max-gap-days"] or 45)
    min_tokens = int(args["--min-tokens"] or 6)
    n_workers = int(args["--n-workers"] or 8)

    run_pipeline(
        s3_bucket=s3_bucket,
        s3_view_input=s3_view_input,
        s3_output_dir=s3_output_dir,
        max_gap_days=max_gap_days,
        min_tokens=min_tokens,
        n_workers=n_workers,
        bucket=bucket,
    )


if __name__ == "__main__":
    main()
