"""Unified single-stage post-processing pipeline from raw passim `out.json/` to Solr-ready outputs.

Replaces the legacy multi-stage chain (`postprocess_textreuse_clusters.py` ->
`postprocess_textreuse_passages.py` -> `passages_by_title_year.py` ->
`compile_cluster_passages.py` -> `dask_orchestration_refinement.py`) with one
cluster-centric pipeline that preserves `pages`/bounding-box coordinates from
raw passim output and emits `impresso-pyindexing`-compatible:

  - `<output>/tr_clusters/`           refined cluster documents
  - `<output>/tr_passages/`           refined passage documents (with `pages` coords + `lcs_*`)
  - `<output>/tr_doc_cluster_index/`  content-item -> final cluster_ids index

Stages (controlled via `--stage`):
  - `bucket`: read raw passim `out.json/part-*.json`, hash-bucket by `crc32(cluster_id) % n_buckets`
              into `<output>/_buckets/passages/bucket=<k>/`.
  - `refine`: refine one bucket (`--bucket=<k>`) or all buckets using the 45-day Strict Episodic
              Model + Louvain + cross-episode linking + unlinked singleton removal + coverage-medoid
              two-phase OCR-tolerant passage trimming; writes `tr_clusters/` and `tr_passages/`.
  - `index`:  build `tr_doc_cluster_index/` from the refined `tr_passages/`.
  - `all`:    run `bucket` -> `refine` -> `index` sequentially.

Usage:
    postprocess_passim.py --log-file=<lf> [--stage=<st>] [--input-path=<ip>] [--output-path=<op>] [--cluster-prefix=<cp>] [--n-buckets=<nb>] [--bucket=<bkt>] [--max-gap-days=<mgd>] [--min-tokens=<mt>] [--max-files=<mf>] [--n-workers=<nw>] [--verbose]

Options:
    --log-file=<lf>         Path to log file.
    --stage=<st>            Pipeline stage: all, bucket, refine, index [default: all].
    --input-path=<ip>       Raw passim `out.json` directory (local or s3://) [default: s3://41-processed-data-staging/textreuse/textreuse_passim_v1-0-0/components/passim_output/out.json].
    --output-path=<op>      Output root directory (local or s3://) [default: s3://130-component-sandbox/textreuse/textreuse_passim_v1-0-0/unified_v1].
    --cluster-prefix=<cp>   Prefix for cluster IDs [default: tr-all-v1-24-].
    --n-buckets=<nb>        Number of cluster hash buckets [default: 256].
    --bucket=<bkt>          Optional single bucket index for `--stage=refine`.
    --max-gap-days=<mgd>    Maximum inactive gap (days) within one episode [default: 45].
    --min-tokens=<mt>       Minimum contiguous matching tokens for Louvain edges [default: 6].
    --max-files=<mf>        Limit raw input files (0 = all, for smoke tests) [default: 0].
    --n-workers=<nw>        Number of local Dask workers [default: 8].
    --verbose               Enable debug logging.
"""

import bz2
import json
import logging
import os
import tempfile
import zlib
from collections import defaultdict
from datetime import date
from typing import Any, Dict, List, Optional, Tuple

# Switch Cloud object store rejects default botocore >= 1.36 upload checksums
os.environ.setdefault("AWS_REQUEST_CHECKSUM_CALCULATION", "when_required")
os.environ.setdefault("AWS_RESPONSE_CHECKSUM_VALIDATION", "when_required")

from docopt import docopt

from scripts.alignment_refinement import refine_cluster_passages_with_medoid
from scripts.link_cross_episode_clusters import link_cross_episodes
from scripts.post_hoc_clustering import recluster_monster_component
from scripts.postprocess_textreuse_clusters import lexicaloverlap

logger = logging.getLogger(__name__)

BUCKET_COLUMNS = [
    "cluster_id",
    "short_cluster_id",
    "ci_id",
    "newspaper",
    "date",
    "begin",
    "end",
    "title",
    "text",
    "pages_json",
    "cluster_size",
    "bucket",
]


def _storage_options(path: str) -> Optional[Dict[str, Any]]:
    if not path.startswith("s3://"):
        return None
    try:
        from impresso_essentials.io.s3 import IMPRESSO_STORAGEOPT
        return IMPRESSO_STORAGEOPT
    except ImportError:
        return {
            "anon": False,
            "key": os.environ.get("SE_ACCESS_KEY") or os.environ.get("AWS_ACCESS_KEY_ID", ""),
            "secret": os.environ.get("SE_SECRET_KEY") or os.environ.get("AWS_SECRET_ACCESS_KEY", ""),
            "client_kwargs": {
                "endpoint_url": os.environ.get("SE_HOST_URL")
                or os.environ.get("S3_ENDPOINT", "https://os.zhdk.cloud.switch.ch/")
            },
        }


def cluster_bucket(cluster_id: str, n_buckets: int) -> int:
    """Stable hash bucket for a cluster ID (independent of Python's hash seed)."""
    return zlib.crc32(cluster_id.encode("utf-8")) % n_buckets


def normalize_passim_record(
    record: Dict[str, Any],
    n_buckets: int,
    cluster_prefix: str = "tr-all-v1-24-",
) -> Optional[Dict[str, Any]]:
    """Normalize a raw passim `out.json` record into the bucketed Parquet schema.

    Preserves `pages` (with bounding-box coordinates) as a JSON string so PyArrow
    can serialize variable nested structures cleanly.
    """
    raw_cluster = record.get("cluster")
    ci_id = record.get("id")
    rec_date = record.get("date")
    if raw_cluster is None or not ci_id or not rec_date:
        return None

    short_cid = f"c{raw_cluster}"
    cluster_id = f"{cluster_prefix}{short_cid}"
    newspaper = record.get("series") or (ci_id.split("-", 1)[0] if "-" in ci_id else "")
    pages = record.get("pages") or []

    return {
        "cluster_id": cluster_id,
        "short_cluster_id": short_cid,
        "ci_id": str(ci_id),
        "newspaper": str(newspaper),
        "date": str(rec_date),
        "begin": int(record.get("begin", 0)),
        "end": int(record.get("end", 0)),
        "title": str(record.get("title") or ""),
        "text": str(record.get("text") or ""),
        "pages_json": json.dumps(pages, ensure_ascii=False),
        "cluster_size": int(record.get("size") or 0),
        "bucket": cluster_bucket(cluster_id, n_buckets),
    }


def _compute_cluster_stats(passages: List[Dict[str, Any]]) -> Dict[str, Any]:
    dates = sorted(p["date"] for p in passages if p.get("date"))
    min_date = dates[0] if dates else None
    max_date = dates[-1] if dates else None
    time_delta = 0
    if min_date and max_date:
        try:
            time_delta = (date.fromisoformat(max_date[:10]) - date.fromisoformat(min_date[:10])).days
        except ValueError:
            time_delta = 0

    doc_ids = sorted({p["ci_id"] for p in passages if p.get("ci_id")})
    newspapers = sorted({
        p.get("newspaper") or (p["ci_id"].split("-", 1)[0] if "-" in p.get("ci_id", "") else "")
        for p in passages
        if p.get("newspaper") or "-" in p.get("ci_id", "")
    })
    passage_refs = [f"{p['ci_id']}@{p['begin']}:{p['end']}" for p in passages]
    texts = [p.get("text", "") for p in passages if p.get("text")]
    overlap = round(lexicaloverlap(texts), 2) if len(texts) >= 2 else (100.0 if len(texts) == 1 else 0.0)

    return {
        "cluster_size": len(passages),
        "min_date": min_date,
        "max_date": max_date,
        "time_delta": time_delta,
        "doc_ids": doc_ids,
        "newspapers": newspapers,
        "passages": passage_refs,
        "lexical_overlap": overlap,
    }


def refine_raw_cluster(
    cluster_id: str,
    passages: List[Dict[str, Any]],
    max_gap_days: int = 45,
    min_tokens: int = 6,
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    """Refine one raw passim cluster into Solr-ready cluster and passage records.

    Returns:
        `(cluster_docs, passage_docs)` matching `impresso-pyindexing` shapes,
        with refined `lcs_*` alignment fields and `related_cluster_ids` links.
    """
    if not passages:
        return [], []

    # Derive stable short cluster ID once (avoids fragile `-c` splitting on custom prefixes)
    base_short_cid = passages[0].get("short_cluster_id") or cluster_id.rsplit("-", 1)[-1]
    for p in passages:
        if not p.get("id"):
            p["id"] = f"{base_short_cid}-{p['ci_id']}@{p['begin']}:{p['end']}"

    orig_stats = _compute_cluster_stats(passages)
    orig_size = len(passages)
    needs_split = (orig_size > 100 or orig_stats["time_delta"] > max_gap_days)

    internal_clusters: List[Dict[str, Any]] = []
    if not needs_split:
        refined_ps = refine_cluster_passages_with_medoid(passages)
        stats = _compute_cluster_stats(refined_ps)
        internal_clusters.append({
            "id": cluster_id,
            "short_id": base_short_cid,
            "passages_dicts": refined_ps,
            "stats": stats,
            "parent_cluster_id": None,
            "parent_cluster_size": None,
        })
    else:
        subclusters = recluster_monster_component(
            passages,
            max_gap_days=max_gap_days,
            min_tokens=min_tokens,
        )
        raw_subs = []
        for idx, sc_passages in enumerate(subclusters):
            sc_passages = refine_cluster_passages_with_medoid(sc_passages)
            stats = _compute_cluster_stats(sc_passages)
            raw_subs.append({
                "id": f"{cluster_id}-sub{idx + 1}",
                "short_id": f"{base_short_cid}-sub{idx + 1}",
                "parent_cluster_id": cluster_id,
                "parent_cluster_size": orig_size,
                "passages": sc_passages,
                "cluster_size": stats["cluster_size"],
                "stats": stats,
            })

        linked = link_cross_episodes(raw_subs)
        for rec in linked:
            # Drop unlinked singletons (drift/boilerplate noise)
            if rec["cluster_size"] < 2 and not rec.get("related_cluster_ids"):
                continue
            internal_clusters.append({
                "id": rec["id"],
                "short_id": rec["short_id"],
                "passages_dicts": rec["passages"],
                "stats": rec["stats"],
                "parent_cluster_id": rec["parent_cluster_id"],
                "parent_cluster_size": rec["parent_cluster_size"],
                "related_cluster_ids": rec.get("related_cluster_ids"),
                "related_cluster_overlaps": rec.get("related_cluster_overlaps"),
                "related_cluster_spans": rec.get("related_cluster_spans"),
            })

    cluster_docs: List[Dict[str, Any]] = []
    passage_docs: List[Dict[str, Any]] = []

    for ic in internal_clusters:
        cid = ic["id"]
        short_cid = ic["short_id"]
        stats = ic["stats"]
        c_doc: Dict[str, Any] = {
            "id": cid,
            "min_date": stats["min_date"],
            "max_date": stats["max_date"],
            "cluster_size": stats["cluster_size"],
            "time_delta": stats["time_delta"],
            "newspapers": stats["newspapers"],
            "passages": stats["passages"],
            "doc_ids": stats["doc_ids"],
            "lexical_overlap": stats["lexical_overlap"],
        }
        if ic.get("parent_cluster_id"):
            c_doc["parent_cluster_id"] = ic["parent_cluster_id"]
            c_doc["parent_cluster_size"] = ic["parent_cluster_size"]
        if ic.get("related_cluster_ids"):
            c_doc["related_cluster_ids"] = ic["related_cluster_ids"]
            c_doc["related_cluster_overlaps"] = ic["related_cluster_overlaps"]
            if ic.get("related_cluster_spans"):
                c_doc["related_cluster_spans"] = ic["related_cluster_spans"]
        cluster_docs.append(c_doc)

        for p in ic["passages_dicts"]:
            pages = p.get("pages")
            if pages is None and p.get("pages_json"):
                pages = json.loads(p["pages_json"])
            p_doc: Dict[str, Any] = {
                "id": f"{short_cid}-{p['ci_id']}@{p['begin']}:{p['end']}",
                "ci_id": p["ci_id"],
                "cluster_id": cid,
                "date": p["date"],
                "begin": int(p["begin"]),
                "end": int(p["end"]),
                "pages": pages if pages is not None else [],
                "text": p.get("text", ""),
                "title": p.get("title", ""),
                "cluster_size": stats["cluster_size"],
                "cluster_time_delta": stats["time_delta"],
                # Keep upstream typo alongside corrected spelling for impresso-pyindexing compatibility
                "cluster_lexial_overlap": stats["lexical_overlap"],
                "cluster_lexical_overlap": stats["lexical_overlap"],
                "lcs_begin": p.get("lcs_begin"),
                "lcs_end": p.get("lcs_end"),
                "lcs_text": p.get("lcs_text"),
                "lcs_token_count": p.get("lcs_token_count"),
            }
            passage_docs.append(p_doc)

    return cluster_docs, passage_docs


def build_doc_cluster_index_records(passage_docs: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Build `tr_doc_cluster_index` records (`docid`, `clusters`, `title_year`) from passages."""
    by_doc: Dict[str, set] = defaultdict(set)
    for p in passage_docs:
        ci_id = p.get("ci_id")
        cid = p.get("cluster_id")
        if ci_id and cid:
            by_doc[ci_id].add(cid)

    records = []
    for ci_id in sorted(by_doc):
        parts = ci_id.split("-")
        title_year = f"{parts[0]}-{parts[1]}" if len(parts) >= 2 else parts[0]
        records.append({
            "docid": ci_id,
            "clusters": str(sorted(by_doc[ci_id])),
            "title_year": title_year,
        })
    return records


def _list_input_files(input_path: str) -> List[str]:
    if input_path.startswith("s3://"):
        import s3fs
        opts = _storage_options(input_path)
        fs = s3fs.S3FileSystem(**opts)
        stripped = input_path[5:].rstrip("/")
        entries = fs.ls(stripped, detail=True)
        files = sorted(
            f"s3://{e['name']}"
            for e in entries
            if e["type"] == "file" and os.path.basename(e["name"]).startswith("part-")
        )
        return files
    else:
        return sorted(
            os.path.join(input_path, f)
            for f in os.listdir(input_path)
            if not f.startswith(".")
            and (f.startswith("part-") or f.endswith((".json", ".jsonl", ".json.gz", ".jsonl.bz2")))
        )


def _open_write(path: str, storage_options: Optional[Dict[str, Any]]):
    if path.startswith("s3://"):
        import s3fs
        fs = s3fs.S3FileSystem(**storage_options)
        return fs.open(path[5:], "wb")
    os.makedirs(os.path.dirname(path), exist_ok=True)
    return open(path, "wb")


def run_bucket_stage(
    input_path: str,
    output_path: str,
    n_buckets: int = 256,
    cluster_prefix: str = "tr-all-v1-24-",
    max_files: int = 0,
    n_workers: int = 8,
) -> None:
    """Stage 1: Read raw passim `out.json/` and hash-bucket into Parquet by `cluster_id`."""
    import dask
    import dask.bag as db
    import pandas as pd
    from dask.distributed import Client, LocalCluster

    files = _list_input_files(input_path)
    if max_files > 0:
        files = files[:max_files]
    logger.info("Stage 1 (bucket): reading %d raw passim files from %s", len(files), input_path)

    tmp_dir = os.environ.get("DASK_TEMPORARY_DIRECTORY") or os.environ.get("TMPDIR") or tempfile.gettempdir()
    os.makedirs(tmp_dir, exist_ok=True)
    dask.config.set({"temporary-directory": tmp_dir})
    cluster = LocalCluster(n_workers=n_workers, threads_per_worker=1, local_directory=tmp_dir)
    client = Client(cluster)
    try:
        in_opts = _storage_options(input_path)
        out_opts = _storage_options(output_path)
        numeric = {"begin": "int64", "end": "int64", "cluster_size": "int64", "bucket": "int64"}
        dtypes = {c: numeric.get(c, "string") for c in BUCKET_COLUMNS}
        meta = pd.DataFrame({c: pd.Series(dtype=t) for c, t in dtypes.items()})

        rows = (
            db.read_text(files, storage_options=in_opts)
            .map(json.loads)
            .map(normalize_passim_record, n_buckets=n_buckets, cluster_prefix=cluster_prefix)
            .filter(lambda r: r is not None)
        )
        df = rows.to_dataframe(meta=meta).astype(dtypes)
        df = df.shuffle("bucket", npartitions=n_buckets).map_partitions(
            lambda part: part.sort_values(["cluster_id", "date", "ci_id", "begin"]),
            meta=meta,
        )
        bucket_out = f"{output_path.rstrip('/')}/_buckets/passages"
        df.to_parquet(bucket_out, partition_on=["bucket"], storage_options=out_opts, write_index=False)
        logger.info("Stage 1 (bucket): wrote %d buckets to %s", n_buckets, bucket_out)
    finally:
        client.close()
        cluster.close()


def run_refine_bucket(
    output_path: str,
    bucket_id: int,
    max_gap_days: int = 45,
    min_tokens: int = 6,
) -> Tuple[int, int]:
    """Stage 2 (single bucket): refine all clusters in `bucket=<bucket_id>` and write `tr_clusters` + `tr_passages`."""
    import pandas as pd

    out_opts = _storage_options(output_path)
    bucket_dir = f"{output_path.rstrip('/')}/_buckets/passages/bucket={bucket_id}"
    df = pd.read_parquet(bucket_dir, storage_options=out_opts)

    clusters_out = f"{output_path.rstrip('/')}/tr_clusters/tr_clusters_b{bucket_id}.jsonl.bz2"
    passages_out = f"{output_path.rstrip('/')}/tr_passages/tr_passages_b{bucket_id}.jsonl.bz2"

    n_clusters = 0
    n_passages = 0
    with _open_write(clusters_out, out_opts) as cf_raw, _open_write(passages_out, out_opts) as pf_raw:
        with bz2.open(cf_raw, "wt", encoding="utf-8") as cf, bz2.open(pf_raw, "wt", encoding="utf-8") as pf:
            for cid, group in df.groupby("cluster_id", sort=False):
                passages = group.to_dict(orient="records")
                c_docs, p_docs = refine_raw_cluster(
                    str(cid),
                    passages,
                    max_gap_days=max_gap_days,
                    min_tokens=min_tokens,
                )
                for c in c_docs:
                    cf.write(json.dumps(c, ensure_ascii=False) + "\n")
                    n_clusters += 1
                for p in p_docs:
                    pf.write(json.dumps(p, ensure_ascii=False) + "\n")
                    n_passages += 1

    logger.info("Stage 2 (refine) bucket=%d: wrote %d clusters, %d passages", bucket_id, n_clusters, n_passages)
    return n_clusters, n_passages


def _scan_passage_file_for_doc_clusters(args: Tuple[str, Optional[Dict[str, Any]]]) -> Dict[str, List[str]]:
    """Read one `tr_passages_b*.jsonl.bz2` file and return `{ci_id: [cluster_ids]}`."""
    fpath, out_opts = args
    local_map: Dict[str, set] = defaultdict(set)
    if fpath.startswith("s3://"):
        import s3fs
        fs = s3fs.S3FileSystem(**out_opts)
        raw_ctx = fs.open(fpath[5:], "rb")
    else:
        raw_ctx = open(fpath, "rb")
    with raw_ctx as raw:
        with bz2.open(raw, "rt", encoding="utf-8") as gz:
            for line in gz:
                if not line.strip():
                    continue
                rec = json.loads(line)
                ci_id = rec.get("ci_id")
                cid = rec.get("cluster_id")
                if ci_id and cid:
                    local_map[ci_id].add(cid)
    return {k: list(v) for k, v in local_map.items()}


def enrich_passage_connected_clusters(
    passage_docs: List[Dict[str, Any]],
    doc_to_clusters: Dict[str, List[str]],
) -> List[Dict[str, Any]]:
    """Attach `connected_clusters` and `n_connected_clusters` to passage records."""
    for p in passage_docs:
        conn = doc_to_clusters.get(p.get("ci_id", ""), [])
        p["connected_clusters"] = conn
        p["n_connected_clusters"] = len(conn)
    return passage_docs


def _enrich_passage_file(args: Tuple[str, Optional[Dict[str, Any]], Dict[str, List[str]]]) -> int:
    """Stream-enrich a single passage shard with `connected_clusters` and replace atomically."""
    import tempfile

    fpath, out_opts, shard_doc_to_clusters = args
    count = 0
    if fpath.startswith("s3://"):
        import s3fs
        fs = s3fs.S3FileSystem(**out_opts)
        tmp_fd, tmp_path = tempfile.mkstemp(suffix=".jsonl.bz2")
        os.close(tmp_fd)
        try:
            with fs.open(fpath[5:], "rb") as raw_in, bz2.open(raw_in, "rt", encoding="utf-8") as gz_in:
                with open(tmp_path, "wb") as raw_out, bz2.open(raw_out, "wt", encoding="utf-8") as gz_out:
                    for line in gz_in:
                        if not line.strip():
                            continue
                        rec = json.loads(line)
                        conn = shard_doc_to_clusters.get(rec.get("ci_id", ""), [])
                        rec["connected_clusters"] = conn
                        rec["n_connected_clusters"] = len(conn)
                        gz_out.write(json.dumps(rec, ensure_ascii=False) + "\n")
                        count += 1
            fs.put_file(tmp_path, fpath[5:])
        finally:
            if os.path.exists(tmp_path):
                os.unlink(tmp_path)
    else:
        tmp_path = f"{fpath}.tmp.{os.getpid()}"
        try:
            with open(fpath, "rb") as raw_in, bz2.open(raw_in, "rt", encoding="utf-8") as gz_in:
                with open(tmp_path, "wb") as raw_out, bz2.open(raw_out, "wt", encoding="utf-8") as gz_out:
                    for line in gz_in:
                        if not line.strip():
                            continue
                        rec = json.loads(line)
                        conn = shard_doc_to_clusters.get(rec.get("ci_id", ""), [])
                        rec["connected_clusters"] = conn
                        rec["n_connected_clusters"] = len(conn)
                        gz_out.write(json.dumps(rec, ensure_ascii=False) + "\n")
                        count += 1
            os.replace(tmp_path, fpath)
        except BaseException:
            if os.path.exists(tmp_path):
                os.unlink(tmp_path)
            raise
    return count


def run_index_stage(output_path: str, n_workers: int = 8, enrich_passages: bool = True) -> int:
    """Stage 3: build `tr_doc_cluster_index` in parallel and enrich `tr_passages` with `connected_clusters`."""
    from concurrent.futures import ProcessPoolExecutor

    out_opts = _storage_options(output_path)
    passages_prefix = f"{output_path.rstrip('/')}/tr_passages"

    if output_path.startswith("s3://"):
        import s3fs
        fs = s3fs.S3FileSystem(**out_opts)
        files = sorted(f"s3://{f}" for f in fs.glob(f"{passages_prefix[5:]}/tr_passages_b*.jsonl.bz2"))
    else:
        files = sorted(
            os.path.join(passages_prefix, f)
            for f in os.listdir(passages_prefix)
            if f.startswith("tr_passages_b") and f.endswith(".jsonl.bz2")
        )

    by_doc: Dict[str, set] = defaultdict(set)
    shard_docs: Dict[str, List[str]] = {}
    workers = max(1, min(n_workers, len(files))) if files else 1
    if workers == 1:
        for fpath in files:
            partial = _scan_passage_file_for_doc_clusters((fpath, out_opts))
            shard_docs[fpath] = list(partial.keys())
            for ci_id, cids in partial.items():
                by_doc[ci_id].update(cids)
    else:
        with ProcessPoolExecutor(max_workers=workers) as pool:
            for fpath, partial in zip(
                files,
                pool.map(_scan_passage_file_for_doc_clusters, [(f, out_opts) for f in files]),
            ):
                shard_docs[fpath] = list(partial.keys())
                for ci_id, cids in partial.items():
                    by_doc[ci_id].update(cids)

    doc_to_clusters = {ci_id: sorted(cids) for ci_id, cids in by_doc.items()}

    idx_out = f"{output_path.rstrip('/')}/tr_doc_cluster_index/tr_doc_cluster_index-0000.jsonl.bz2"
    with _open_write(idx_out, out_opts) as raw:
        with bz2.open(raw, "wt", encoding="utf-8") as gz:
            for ci_id in sorted(doc_to_clusters):
                parts = ci_id.split("-")
                title_year = f"{parts[0]}-{parts[1]}" if len(parts) >= 2 else parts[0]
                gz.write(json.dumps({
                    "docid": ci_id,
                    "clusters": str(doc_to_clusters[ci_id]),
                    "title_year": title_year,
                }) + "\n")

    logger.info("Stage 3 (index): wrote %d doc-cluster index records to %s", len(doc_to_clusters), idx_out)

    if enrich_passages and files:
        tasks = [
            (fpath, out_opts, {ci_id: doc_to_clusters[ci_id] for ci_id in shard_docs.get(fpath, ())})
            for fpath in files
        ]
        if workers == 1:
            for task in tasks:
                _enrich_passage_file(task)
        else:
            with ProcessPoolExecutor(max_workers=workers) as pool:
                list(pool.map(_enrich_passage_file, tasks))
        logger.info("Stage 3 (index): enriched %d passage files with connected_clusters", len(files))

    return len(doc_to_clusters)


def main() -> None:
    args = docopt(__doc__)
    logging.basicConfig(
        level=logging.DEBUG if args["--verbose"] else logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        handlers=[logging.FileHandler(args["--log-file"]), logging.StreamHandler()],
    )
    for noisy in ("botocore", "aiobotocore", "s3fs", "urllib3"):
        logging.getLogger(noisy).setLevel(logging.WARNING)

    stage = args["--stage"]
    input_path = args["--input-path"]
    output_path = args["--output-path"]
    cluster_prefix = args["--cluster-prefix"]
    n_buckets = int(args["--n-buckets"])
    bucket = args["--bucket"]
    max_gap_days = int(args["--max-gap-days"])
    min_tokens = int(args["--min-tokens"])
    max_files = int(args["--max-files"])
    n_workers = int(args["--n-workers"])

    if stage in ("all", "bucket"):
        run_bucket_stage(
            input_path=input_path,
            output_path=output_path,
            n_buckets=n_buckets,
            cluster_prefix=cluster_prefix,
            max_files=max_files,
            n_workers=n_workers,
        )

    if stage in ("all", "refine"):
        if bucket is not None:
            run_refine_bucket(output_path, int(bucket), max_gap_days=max_gap_days, min_tokens=min_tokens)
        else:
            for b in range(n_buckets):
                try:
                    run_refine_bucket(output_path, b, max_gap_days=max_gap_days, min_tokens=min_tokens)
                except FileNotFoundError:
                    continue

    if stage in ("all", "index"):
        run_index_stage(output_path, n_workers=n_workers)


if __name__ == "__main__":
    main()
