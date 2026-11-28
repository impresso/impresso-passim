"""Post-postprocessing script to link sub-clusters from the same parent cluster
whose medoids share a strong contiguous text match across temporal episodes.

Usage:
    link_cross_episode_clusters.py --input=<in> --output=<out> [--min-tokens=<mt>]

Options:
    --input=<in>        Input JSONL or .jsonl.bz2 file (local or s3://).
    --output=<out>      Output JSONL or .jsonl.bz2 file (local or s3://).
    --min-tokens=<mt>   Minimum contiguous matching tokens between medoids [default: 12].
"""

import bz2
import json
import os
from collections import defaultdict
from typing import Any, Dict, List

from docopt import docopt

from scripts.alignment_refinement import longest_contiguous_matching_span


def _medoid_text(cluster: Dict[str, Any]) -> str:
    """Return the longest passage text in a cluster as its representative medoid."""
    passages = cluster.get("passages") or []
    texts = [p.get("text", "") for p in passages if isinstance(p, dict) and p.get("text")]
    return max(texts, key=len) if texts else ""


def link_cross_episodes(
    records: List[Dict[str, Any]],
    min_tokens: int = 12,
) -> List[Dict[str, Any]]:
    """Add `related_cluster_ids` to sub-clusters sharing `parent_cluster_id` whose medoids match."""
    by_parent: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    for rec in records:
        pid = rec.get("parent_cluster_id")
        if pid:
            by_parent[pid].append(rec)

    for pid, subs in by_parent.items():
        if len(subs) < 2:
            continue
        medoids = [_medoid_text(s) for s in subs]
        links: Dict[str, List[str]] = {s["id"]: [] for s in subs}
        overlaps: Dict[str, Dict[str, int]] = {s["id"]: {} for s in subs}
        for i in range(len(subs)):
            if not medoids[i]:
                continue
            for j in range(i + 1, len(subs)):
                if not medoids[j]:
                    continue
                match = longest_contiguous_matching_span(
                    medoids[i], medoids[j], min_tokens=min_tokens
                )
                cnt = match["token_count"]
                if cnt >= min_tokens:
                    sid_i, sid_j = subs[i]["id"], subs[j]["id"]
                    links[sid_i].append(sid_j)
                    links[sid_j].append(sid_i)
                    overlaps[sid_i][sid_j] = cnt
                    overlaps[sid_j][sid_i] = cnt
        for s in subs:
            if links[s["id"]]:
                s["related_cluster_ids"] = sorted(links[s["id"]])
                s["related_cluster_overlaps"] = overlaps[s["id"]]

    return records


def _read_jsonl(path: str) -> List[Dict[str, Any]]:
    opener = bz2.open if path.endswith(".bz2") else open
    with opener(path, "rt", encoding="utf-8") as f:
        return [json.loads(line) for line in f if line.strip()]


def _write_jsonl(path: str, records: List[Dict[str, Any]]) -> None:
    opener = bz2.open if path.endswith(".bz2") else open
    with opener(path, "wt", encoding="utf-8") as f:
        for rec in records:
            f.write(json.dumps(rec) + "\n")


def main() -> None:
    args = docopt(__doc__)
    min_tokens = int(args["--min-tokens"] or 12)
    records = _read_jsonl(args["--input"])
    linked = link_cross_episodes(records, min_tokens=min_tokens)
    _write_jsonl(args["--output"], linked)


if __name__ == "__main__":
    main()
