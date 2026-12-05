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

from scripts.alignment_refinement import (
    align_two_phase_with_ocr,
    expand_boundary_punctuation,
    longest_contiguous_matching_span,
)


def _medoid_text(cluster: Dict[str, Any]) -> str:
    """Return the longest passage text in a cluster as its representative medoid."""
    passages = cluster.get("passages") or []
    texts = [p.get("text", "") for p in passages if isinstance(p, dict) and p.get("text")]
    return max(texts, key=len) if texts else ""


def link_cross_episodes(
    records: List[Dict[str, Any]],
    min_tokens: int = 12,
    trim_linked_singletons: bool = True,
) -> List[Dict[str, Any]]:
    """Add `related_cluster_ids`, `related_cluster_overlaps`, and `related_cluster_spans`
    to sub-clusters sharing `parent_cluster_id` whose medoids match.

    When `trim_linked_singletons` is True, 1-passage sub-clusters that have at least one
    cross-episode link have their `lcs_begin`/`lcs_end`/`lcs_text` trimmed against their
    strongest linked episode's medoid so unrelated surrounding text is excluded.
    """
    by_parent: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    for rec in records:
        pid = rec.get("parent_cluster_id")
        if pid:
            by_parent[pid].append(rec)

    for pid, subs in by_parent.items():
        if len(subs) < 2:
            continue
        medoids = [_medoid_text(s) for s in subs]
        medoid_by_id = {s["id"]: medoids[idx] for idx, s in enumerate(subs)}
        links: Dict[str, List[str]] = {s["id"]: [] for s in subs}
        overlaps: Dict[str, Dict[str, int]] = {s["id"]: {} for s in subs}
        spans: Dict[str, Dict[str, Dict[str, Any]]] = {s["id"]: {} for s in subs}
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
                    span_a = match.get("char_span_a")
                    span_b = match.get("char_span_b")
                    if span_a:
                        spans[sid_i][sid_j] = {
                            "begin": span_a[0],
                            "end": span_a[1],
                            "text": medoids[i][span_a[0]:span_a[1]],
                        }
                    if span_b:
                        spans[sid_j][sid_i] = {
                            "begin": span_b[0],
                            "end": span_b[1],
                            "text": medoids[j][span_b[0]:span_b[1]],
                        }
        for s in subs:
            sid = s["id"]
            if links[sid]:
                s["related_cluster_ids"] = sorted(links[sid])
                s["related_cluster_overlaps"] = overlaps[sid]
                if spans[sid]:
                    s["related_cluster_spans"] = spans[sid]

                # Trim 1-passage linked episodes against their strongest linked episode's medoid
                passages = s.get("passages") or []
                if trim_linked_singletons and len(passages) == 1 and isinstance(passages[0], dict):
                    p = passages[0]
                    p_text = p.get("text") or ""
                    best_partner = max(
                        links[sid],
                        key=lambda partner_id: (overlaps[sid][partner_id], partner_id),
                    )
                    partner_text = medoid_by_id.get(best_partner, "")
                    if p_text and partner_text:
                        alignment = align_two_phase_with_ocr(
                            p_text, partner_text, min_anchor_tokens=6
                        )
                        spans_a = alignment.get("spans_a") or []
                        total_tokens = alignment.get("total_matched_tokens", 0)
                        if spans_a and total_tokens >= min_tokens:
                            rel_start, rel_end = expand_boundary_punctuation(
                                p_text, spans_a[0][0], spans_a[-1][1]
                            )
                            base_begin = int(p.get("begin") or 0)
                            p["lcs_begin"] = base_begin + rel_start
                            p["lcs_end"] = base_begin + rel_end
                            p["lcs_text"] = p_text[rel_start:rel_end]
                            p["lcs_token_count"] = total_tokens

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
