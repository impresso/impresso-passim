"""Compile a cluster-centric view of text-reuse passages.

The passim post-processing outputs are passage-centric: `tr_passages` is stored per
newspaper-year (see `passages_by_title_year.py`) and `tr_clusters` only lists passage
ids (`<ci_id>@<begin>:<end>`). Cluster refinement (`dask_orchestration_refinement.py`,
`notebooks/explore_cluster_refinement.ipynb`) needs, per cluster, every passage with
its date and text. This script regroups `tr_passages` by cluster once and writes:

- `<output>/passages/`  Parquet, one row per passage, hive-partitioned by
  `bucket = crc32(cluster_id) % n_buckets` and sorted by (cluster_id, date, id)
  within each file. To read one cluster, compute its bucket with `cluster_bucket()`
  and read only that partition with a `cluster_id` filter.
- `<output>/clusters/`  Parquet, one row per cluster: size reported by passim,
  passages found, dates, newspapers and bucket. Use it to select clusters
  (e.g. monster candidates) and to check completeness.

No join with `tr_clusters` is needed: passage records already carry
`cluster_id`, `cluster_size` and `cluster_time_delta` (see the impresso-pyindexing
text-reuse importer for the record schema).

Usage:
    compile_cluster_passages.py --log-file=<lf> [--s3-bucket=<sb>] [--passage-input=<pi>] [--output-bucket=<ob>] [--output-dir=<od>] [--n-buckets=<nb>] [--min-cluster-size=<mcs>] [--min-time-delta=<mtd>] [--titles=<t>] [--max-files=<mf>] [--local-output=<lo>] [--n-workers=<nw>] [--verbose]

Options:
    --log-file=<lf>             Path to log file.
    --s3-bucket=<sb>            S3 bucket [default: 41-processed-data-staging].
    --passage-input=<pi>        Prefix of the per-title-year passages [default: textreuse/textreuse_passim_v1-0-0/results/tr_passages].
    --output-bucket=<ob>        S3 bucket to write to (default: same as --s3-bucket).
    --output-dir=<od>           Output prefix in the output bucket [default: textreuse/textreuse_passim_v1-0-0/results/tr_clusters_with_passages].
    --n-buckets=<nb>            Number of cluster hash buckets [default: 256].
    --min-cluster-size=<mcs>    Keep clusters with at least this many passages (OR-combined with --min-time-delta) [default: 0].
    --min-time-delta=<mtd>      Keep clusters spanning at least this many days (OR-combined with --min-cluster-size) [default: 0].
    --titles=<t>                Comma-separated newspaper codes to read (default: all).
    --max-files=<mf>            Only read the first N input files (for test runs; 0 = all) [default: 0].
    --local-output=<lo>         Write to this local directory instead of S3 (test runs; S3 is then only read).
    --n-workers=<nw>            Number of local Dask workers [default: 8].
    --verbose                   Enable debug logging.
"""

import json
import logging
import os
import tempfile
import zlib

import dask

# botocore >= 1.36 sends CRC checksums on uploads by default, which the Switch
# object store rejects (MissingContentLength on UploadPart). Only send them when
# the operation requires it. Must be set before boto clients are created.
os.environ.setdefault("AWS_REQUEST_CHECKSUM_CALCULATION", "when_required")
os.environ.setdefault("AWS_RESPONSE_CHECKSUM_VALIDATION", "when_required")
from typing import Any, Dict, List, Optional

from docopt import docopt

logger = logging.getLogger(__name__)

# Columns of the passage view, in output order. `cluster_lexical_overlap` corrects the
# misspelled upstream field `cluster_lexial_overlap`.
PASSAGE_COLUMNS = [
    "cluster_id",
    "id",
    "ci_id",
    "newspaper",
    "date",
    "begin",
    "end",
    "title",
    "text",
    "cluster_size",
    "cluster_time_delta",
    "cluster_lexical_overlap",
    "bucket",
]


def cluster_bucket(cluster_id: str, n_buckets: int) -> int:
    """Stable bucket of a cluster id (crc32, independent of Python's hash seed)."""
    return zlib.crc32(cluster_id.encode("utf-8")) % n_buckets


def newspaper_from_ci_id(ci_id: str) -> str:
    """Newspaper code of a content-item id `<np>-<yyyy>-<mm>-<dd>-<ed>-i<nnnn>`."""
    return ci_id.split("-", 1)[0]


def is_selected(record: Dict[str, Any], min_cluster_size: int = 0, min_time_delta: int = 0) -> bool:
    """Whether the passage's cluster passes the size OR time-span threshold.

    With both thresholds at 0 every passage is kept.
    """
    if min_cluster_size <= 0 and min_time_delta <= 0:
        return True
    size_ok = min_cluster_size > 0 and (record.get("cluster_size") or 0) >= min_cluster_size
    span_ok = min_time_delta > 0 and (record.get("cluster_time_delta") or 0) >= min_time_delta
    return size_ok or span_ok


def to_passage_row(record: Dict[str, Any], n_buckets: int) -> Optional[Dict[str, Any]]:
    """Project a `tr_passages` record onto the passage-view columns.

    Returns None for records without a cluster id, content-item id or date.
    Page/region coordinates are dropped: refinement only needs offsets and text.
    """
    cluster_id = record.get("cluster_id")
    ci_id = record.get("ci_id")
    if not cluster_id or not ci_id or not record.get("date"):
        return None
    overlap = record.get("cluster_lexical_overlap", record.get("cluster_lexial_overlap"))
    return {
        "cluster_id": cluster_id,
        "id": record.get("id"),
        "ci_id": ci_id,
        "newspaper": newspaper_from_ci_id(ci_id),
        "date": record["date"],
        "begin": int(record.get("begin", 0)),
        "end": int(record.get("end", 0)),
        "title": record.get("title") or "",
        "text": record.get("text") or "",
        "cluster_size": int(record.get("cluster_size") or 0),
        "cluster_time_delta": int(record.get("cluster_time_delta") or 0),
        "cluster_lexical_overlap": float(overlap) if overlap is not None else float("nan"),
        "bucket": cluster_bucket(cluster_id, n_buckets),
    }


def read_cluster_passages(output_root: str, cluster_id: str, n_buckets: int, storage_options=None):
    """Load all passages of one cluster from the compiled view as a pandas DataFrame."""
    import pandas as pd

    return pd.read_parquet(
        f"{output_root.rstrip('/')}/passages",
        filters=[("bucket", "==", cluster_bucket(cluster_id, n_buckets)), ("cluster_id", "==", cluster_id)],
        storage_options=storage_options,
    ).sort_values(["date", "id"])


def run(
    s3_bucket: str,
    passage_input: str,
    output_dir: str,
    n_buckets: int,
    min_cluster_size: int,
    min_time_delta: int,
    max_files: int,
    n_workers: int,
    local_output: Optional[str] = None,
    output_bucket: Optional[str] = None,
    titles: Optional[List[str]] = None,
) -> None:
    import pandas as pd
    import dask.bag as db
    from dask.distributed import Client, LocalCluster
    import s3fs
    from impresso_essentials.io.s3 import IMPRESSO_STORAGEOPT

    input_glob = f"{s3_bucket}/{passage_input.strip('/')}/*/*.jsonl.bz2"
    if local_output:
        output_root, out_opts = local_output.rstrip("/"), None
    else:
        output_root, out_opts = f"s3://{output_bucket or s3_bucket}/{output_dir.strip('/')}", IMPRESSO_STORAGEOPT

    # s3fs glob (impresso_essentials.fixed_s3fs_glob supports a single '*' only)
    files = sorted(s3fs.S3FileSystem(**IMPRESSO_STORAGEOPT).glob(input_glob))
    if titles:
        files = [f for f in files if f.split("/")[-2] in set(titles)]
    if max_files:
        files = files[:max_files]
    logger.info("Reading %d passage files from s3://%s", len(files), input_glob)
    logger.info("Writing cluster view to %s (n_buckets=%d)", output_root, n_buckets)

    tmp_dir = (
        os.environ.get("DASK_TEMPORARY_DIRECTORY")
        or os.environ.get("TMPDIR")
        or tempfile.gettempdir()
    )
    os.makedirs(tmp_dir, exist_ok=True)
    dask.config.set({"temporary-directory": tmp_dir})
    cluster = LocalCluster(n_workers=n_workers, threads_per_worker=1, local_directory=tmp_dir)
    client = Client(cluster)
    logger.info("Dask dashboard: %s", client.dashboard_link)
    try:
        numeric = {"begin": "int64", "end": "int64", "cluster_size": "int64",
                   "cluster_time_delta": "int64", "cluster_lexical_overlap": "float64", "bucket": "int64"}
        dtypes = {c: numeric.get(c, "string") for c in PASSAGE_COLUMNS}
        meta = pd.DataFrame({c: pd.Series(dtype=t) for c, t in dtypes.items()})
        rows = (
            db.read_text([f"s3://{f}" for f in files], storage_options=IMPRESSO_STORAGEOPT)
            .map(json.loads)
            .filter(lambda r: is_selected(r, min_cluster_size, min_time_delta))
            .map(to_passage_row, n_buckets=n_buckets)
            .filter(lambda r: r is not None)
        )
        passages = rows.to_dataframe(meta=meta).astype(dtypes)

        # Co-locate each bucket in one partition, then sort rows within it.
        passages = passages.shuffle("bucket", npartitions=n_buckets).map_partitions(
            lambda df: df.sort_values(["cluster_id", "date", "id"]), meta=meta
        )
        passages.to_parquet(
            f"{output_root}/passages",
            partition_on=["bucket"],
            storage_options=out_opts,
            write_index=False,
        )
        logger.info("Wrote passage view.")

        # Summarize from the written view instead of keeping the shuffled data in memory.
        import dask.dataframe as dd
        passages = dd.read_parquet(
            f"{output_root}/passages",
            columns=["cluster_id", "id", "newspaper", "date", "cluster_size", "cluster_time_delta", "bucket"],
            storage_options=out_opts,
        )

        grouped = passages.groupby("cluster_id")
        summary = grouped.agg(
            cluster_size=("cluster_size", "first"),
            n_passages_found=("id", "count"),
            cluster_time_delta=("cluster_time_delta", "first"),
            min_date=("date", "min"),
            max_date=("date", "max"),
            bucket=("bucket", "first"),
        )
        summary["n_newspapers"] = grouped["newspaper"].nunique()
        summary = summary.reset_index()
        summary.to_parquet(f"{output_root}/clusters", storage_options=out_opts, write_index=False)

        incomplete = int((summary["n_passages_found"] != summary["cluster_size"]).sum().compute())
        n_clusters = int(summary.shape[0].compute())
        logger.info("Wrote cluster summary: %d clusters, %d with n_passages_found != cluster_size.",
                    n_clusters, incomplete)
        if incomplete and not (max_files or titles):
            logger.warning("%d clusters are incomplete; check the input partition.", incomplete)
    finally:
        client.close()
        cluster.close()


def main() -> None:
    args = docopt(__doc__)
    logging.basicConfig(
        filename=args["--log-file"],
        level=logging.DEBUG if args["--verbose"] else logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )
    run(
        s3_bucket=args["--s3-bucket"],
        passage_input=args["--passage-input"],
        output_dir=args["--output-dir"],
        n_buckets=int(args["--n-buckets"]),
        min_cluster_size=int(args["--min-cluster-size"]),
        min_time_delta=int(args["--min-time-delta"]),
        max_files=int(args["--max-files"]),
        n_workers=int(args["--n-workers"]),
        local_output=args["--local-output"],
        output_bucket=args["--output-bucket"],
        titles=[t.strip() for t in args["--titles"].split(",") if t.strip()] if args["--titles"] else None,
    )


if __name__ == "__main__":
    main()
