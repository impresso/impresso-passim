"""Compute summary statistics across refined text-reuse clusters on S3.

Usage:
    compute_refined_stats.py [--s3-bucket=<sb>] [--s3-prefix=<sp>] [--n-workers=<nw>] [--output=<out>]

Options:
    --s3-bucket=<sb>    S3 bucket [default: 130-component-sandbox].
    --s3-prefix=<sp>    S3 prefix containing refined_clusters_b*.jsonl.bz2 [default: textreuse/textreuse_passim_v1-0-0/results/refined].
    --n-workers=<nw>    Number of parallel worker processes [default: 16].
    --output=<out>      Optional path to write JSON summary.
"""

import bz2
import json
from collections import Counter
from concurrent.futures import ProcessPoolExecutor
from typing import Any, Dict

import s3fs
from docopt import docopt
from impresso_essentials.io.s3 import IMPRESSO_STORAGEOPT


def _process_file(s3_path: str) -> Dict[str, Any]:
    fs = s3fs.S3FileSystem(**IMPRESSO_STORAGEOPT)
    total = 0
    sub = 0
    singletons = 0
    sub_singletons = 0
    parents = set()
    sum_size = 0
    min_size = None
    max_size = 0
    sum_td = 0
    max_td = 0
    sum_lex = 0.0
    papers: Counter = Counter()

    with fs.open(s3_path, "rb") as raw:
        with bz2.open(raw, "rt", encoding="utf-8") as gz:
            for line in gz:
                rec = json.loads(line)
                total += 1
                parent = rec.get("parent_cluster_id")
                if parent is not None:
                    sub += 1
                    parents.add(parent)
                size = int(rec.get("size", len(rec.get("passages", []))))
                if size == 1:
                    singletons += 1
                    if parent is not None:
                        sub_singletons += 1
                td = int(rec.get("time_delta", 0))
                lex = float(rec.get("lexical_overlap", 0.0))

                sum_size += size
                if min_size is None or size < min_size:
                    min_size = size
                if size > max_size:
                    max_size = size
                sum_td += td
                if td > max_td:
                    max_td = td
                sum_lex += lex

                for p in rec.get("passages", []):
                    if isinstance(p, dict):
                        np_code = p.get("newspaper")
                        if not np_code:
                            ci_id = p.get("ci_id") or ""
                            np_code = ci_id.split("-", 1)[0] if "-" in ci_id else ""
                    else:
                        s = str(p)
                        parts = s.split("-")
                        # Passage id format: c<n>-<NP>-<YYYY>-... or <NP>-<YYYY>-...
                        np_code = parts[1] if len(parts) > 1 and parts[0].startswith("c") and parts[0][1:].isdigit() else (parts[0] if len(parts) > 1 else "")
                    if np_code:
                        papers[np_code] += 1

    return {
        "total": total,
        "sub": sub,
        "singletons": singletons,
        "sub_singletons": sub_singletons,
        "parents": parents,
        "sum_size": sum_size,
        "min_size": min_size,
        "max_size": max_size,
        "sum_td": sum_td,
        "max_td": max_td,
        "sum_lex": sum_lex,
        "papers": papers,
    }


def compute_stats(s3_bucket: str, s3_prefix: str, n_workers: int) -> Dict[str, Any]:
    fs = s3fs.S3FileSystem(**IMPRESSO_STORAGEOPT)
    files = sorted(fs.glob(f"{s3_bucket}/{s3_prefix.strip('/')}/refined_clusters_b*.jsonl.bz2"))

    total = 0
    sub = 0
    singletons = 0
    sub_singletons = 0
    parents = set()
    sum_size = 0
    min_sizes = []
    max_size = 0
    sum_td = 0
    max_td = 0
    sum_lex = 0.0
    papers: Counter = Counter()

    with ProcessPoolExecutor(max_workers=n_workers) as pool:
        for res in pool.map(_process_file, files):
            total += res["total"]
            sub += res["sub"]
            singletons += res["singletons"]
            sub_singletons += res["sub_singletons"]
            parents.update(res["parents"])
            sum_size += res["sum_size"]
            if res["min_size"] is not None:
                min_sizes.append(res["min_size"])
            if res["max_size"] > max_size:
                max_size = res["max_size"]
            sum_td += res["sum_td"]
            if res["max_td"] > max_td:
                max_td = res["max_td"]
            sum_lex += res["sum_lex"]
            papers.update(res["papers"])

    return {
        "files_processed": len(files),
        "total_clusters": total,
        "unsplit_clusters": total - sub,
        "sub_clusters": sub,
        "singleton_clusters": singletons,
        "singleton_sub_clusters": sub_singletons,
        "split_parent_clusters": len(parents),
        "total_passages": int(sum_size),
        "size_stats": {
            "min": min(min_sizes) if min_sizes else 0,
            "mean": round(sum_size / total, 4) if total else 0.0,
            "max": max_size,
        },
        "time_delta_days_stats": {
            "mean": round(sum_td / total, 4) if total else 0.0,
            "max": max_td,
        },
        "mean_lexical_overlap": round(sum_lex / total, 4) if total else 0.0,
        "top_newspapers": dict(papers.most_common(30)),
        "n_newspapers": len(papers),
    }


def main() -> None:
    args = docopt(__doc__)
    stats = compute_stats(
        s3_bucket=args["--s3-bucket"],
        s3_prefix=args["--s3-prefix"],
        n_workers=int(args["--n-workers"]),
    )
    print(json.dumps(stats, indent=2), flush=True)
    if args["--output"]:
        with open(args["--output"], "w", encoding="utf-8") as f:
            json.dump(stats, f, indent=2)


if __name__ == "__main__":
    main()
