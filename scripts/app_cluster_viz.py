"""Gradio app to visualize refined text-reuse clusters and their passages from S3.

Usage:
    PYTHONPATH=. python scripts/app_cluster_viz.py
"""

import bz2
import difflib
import html
import json
import os
import random
import re
from collections import Counter
from typing import Any, Dict, List, Optional, Tuple

import boto3
import gradio as gr
import pandas as pd
from dotenv import load_dotenv

load_dotenv()

DEFAULT_BUCKET = "130-component-sandbox"
DEFAULT_PREFIX = os.environ.get("REFINED_PREFIX", "textreuse/textreuse_passim_v1-0-0/results/refined_v3_45d")


def _s3_client():
    return boto3.client(
        "s3",
        endpoint_url=os.environ.get("SE_HOST_URL") or os.environ.get("S3_ENDPOINT", "https://os.zhdk.cloud.switch.ch/"),
        aws_access_key_id=os.environ.get("SE_ACCESS_KEY") or os.environ.get("AWS_ACCESS_KEY_ID"),
        aws_secret_access_key=os.environ.get("SE_SECRET_KEY") or os.environ.get("AWS_SECRET_ACCESS_KEY"),
    )


def _sample_from_partition(
    bucket: str,
    prefix: str,
    partition: str,
    kind: str,
    cluster_id_query: str = "",
    newspaper_filter: str = "",
    max_scan: int = 2000,
) -> Optional[Dict[str, Any]]:
    key = f"{prefix.rstrip('/')}/refined_clusters_b{int(partition)}-0.jsonl.bz2"
    obj = _s3_client().get_object(Bucket=bucket, Key=key)
    decomp = bz2.BZ2Decompressor()
    buf = b""
    matches: List[Dict[str, Any]] = []
    scanned = 0

    for chunk in obj["Body"].iter_chunks(chunk_size=65536):
        buf += decomp.decompress(chunk)
        while b"\n" in buf:
            line, buf = buf.split(b"\n", 1)
            if not line.strip():
                continue
            rec = json.loads(line)
            scanned += 1
            if cluster_id_query:
                if rec.get("id") == cluster_id_query or rec.get("parent_cluster_id") == cluster_id_query:
                    return rec
            else:
                if rec.get("cluster_size", 0) < 2:
                    continue
                if newspaper_filter:
                    news = set(rec.get("newspapers") or []) | {
                        p.get("newspaper", "") for p in (rec.get("passages") or []) if isinstance(p, dict)
                    }
                    if newspaper_filter.upper() not in {n.upper() for n in news if n}:
                        continue
                if kind == "All":
                    matches.append(rec)
                elif kind == "Monster sub-clusters" and rec.get("is_monster_drift"):
                    matches.append(rec)
                elif kind == "Cross-episode linked" and rec.get("related_cluster_ids"):
                    matches.append(rec)
            if not cluster_id_query and scanned >= max_scan and matches:
                return random.choice(matches)
    return random.choice(matches) if matches else None


def _render_alignment_html(passages: List[Dict[str, Any]], reverse_ref: bool = False) -> str:
    """Render word-level alignment of passages against the cluster medoid as HTML."""
    if not passages:
        return ""
    picker = min if reverse_ref else max
    medoid_idx = picker(range(len(passages)), key=lambda i: len(passages[i].get("text") or ""))
    medoid = passages[medoid_idx].get("refined_text") or passages[medoid_idx].get("lcs_text") or passages[medoid_idx].get("text") or ""
    ref_words = re.findall(r"\w+|[^\w\s]", medoid)

    legend = (
        '<div style="margin-bottom:8px;padding:6px 8px;background:#f7fafc;border:1px solid #e2e8f0;border-radius:4px;font-size:12px;">'
        '<b>Alignment vs. Medoid:</b> '
        '<span style="background:#d4edda;padding:1px 4px;border-radius:2px;">Phase 1 Exact Anchor (&ge;3 tokens)</span> '
        '<span style="background:#fff3cd;padding:1px 4px;border-radius:2px;">OCR / lexical variant</span> '
        '<span style="color:#94a3b8;text-decoration:line-through;background:#f1f5f9;padding:1px 4px;border-radius:2px;">Trimmed</span>'
        '</div>'
    )

    rows_html = []
    for idx, p in enumerate(passages[:50]):
        full_text = p.get("text") or ""
        refined_text = p.get("refined_text") or p.get("lcs_text") or ""
        lead_trim, kept_text, trail_trim = "", full_text, ""
        if refined_text and refined_text in full_text:
            pos = full_text.find(refined_text)
            lead_trim = full_text[:pos]
            kept_text = refined_text
            trail_trim = full_text[pos + len(refined_text):]

            # Absorb trivial boundary punctuation/whitespace into kept_text so single dots/newlines are not marked trimmed
            if lead_trim and not re.search(r"\w", lead_trim) and len(lead_trim.strip()) <= 3:
                kept_text = lead_trim + kept_text
                lead_trim = ""
            if trail_trim and not re.search(r"\w", trail_trim) and len(trail_trim.strip()) <= 3:
                kept_text = kept_text + trail_trim
                trail_trim = ""
            lead_trim = lead_trim.strip()
            trail_trim = trail_trim.strip()

        words = re.findall(r"\w+|[^\w\s]", kept_text)
        sm = difflib.SequenceMatcher(None, ref_words, words)
        spans = []
        if lead_trim:
            spans.append(f'<span style="color:#94a3b8;text-decoration:line-through;background:#f1f5f9;padding:1px 2px;border-radius:2px;">{html.escape(lead_trim)}</span>')
        for tag, _, _, j1, j2 in sm.get_opcodes():
            chunk = html.escape(" ".join(words[j1:j2]))
            if not chunk:
                continue
            if tag == "equal" and (j2 - j1) >= 3:
                spans.append(f'<span style="background:#d4edda;padding:1px 2px;border-radius:2px;">{chunk}</span>')
            elif tag in ("equal", "replace"):
                spans.append(f'<span style="background:#fff3cd;padding:1px 2px;border-radius:2px;">{chunk}</span>')
            elif tag == "insert":
                spans.append(chunk)
        if trail_trim:
            spans.append(f'<span style="color:#94a3b8;text-decoration:line-through;background:#f1f5f9;padding:1px 2px;border-radius:2px;">{html.escape(trail_trim)}</span>')
        ci_id = p.get("ci_id", "")
        meta = html.escape(f"{p.get('date', '')} | {p.get('newspaper', '')} | ")
        ci_link = (
            f'<a href="https://dev.impresso-project.ch/app/article/{html.escape(ci_id)}" target="_blank" rel="noopener noreferrer">{html.escape(ci_id)}</a>'
            if ci_id else ""
        )
        badge = ' <span style="background:#2b6cb0;color:white;padding:1px 5px;border-radius:3px;font-size:11px;">MEDOID</span>' if idx == medoid_idx else ""
        rows_html.append(
            f'<div style="margin-bottom:8px;padding:6px;border:1px solid #e2e8f0;border-radius:4px;">'
            f'<div style="font-size:12px;color:#4a5568;margin-bottom:4px;"><b>{meta}{ci_link}</b>{badge}</div>'
            f'<div style="font-family:monospace;font-size:12px;line-height:1.5;">{" ".join(spans)}</div>'
            f'</div>'
        )
    return legend + '<div style="max-height:420px;overflow-y:auto;">' + "".join(rows_html) + "</div>"


def _render_cluster(rec: Optional[Dict[str, Any]], reverse_ref: bool = False) -> Tuple[str, pd.DataFrame, str, pd.DataFrame, Any]:
    if not rec:
        return "No matching cluster found.", pd.DataFrame({"month": [], "count": []}), "", pd.DataFrame(), gr.update(choices=[], value=None)

    cid = rec.get("id")
    pid = rec.get("parent_cluster_id")
    sz = rec.get("cluster_size")
    dmin, dmax, td = rec.get("min_date"), rec.get("max_date"), rec.get("time_delta")
    news = rec.get("newspapers")
    rel = rec.get("related_cluster_ids")

    md = (
        f"### `{cid}`\n"
        f"- **Parent**: `{pid}` | **Size**: {sz} | **Dates**: `{dmin}` .. `{dmax}` (`{td}d`)\n"
        f"- **Newspapers**: `{news}`\n"
    )
    if rel:
        md += f"- **Related episodes**: `{rel}`\n"

    passages = [p for p in (rec.get("passages") or []) if isinstance(p, dict)]
    raw_texts = [p.get("text") or "" for p in passages]
    ref_texts = [p.get("refined_text") or p.get("lcs_text") or p.get("text") or "" for p in passages]

    def _lo(texts):
        tsets = [set(re.sub(r'[().,;:!0-9"{}\][»«]', "", t).lower().split()) for t in texts]
        tsets = [s for s in tsets if s]
        if len(tsets) <= 1:
            return 100.0 if len(tsets) == 1 else 0.0
        tot, prs = 0.0, 0
        for i in range(len(tsets)):
            for j in range(i + 1, len(tsets)):
                u = len(tsets[i] | tsets[j])
                if u > 0:
                    tot += len(tsets[i] & tsets[j]) / u
                    prs += 1
        return round((tot / prs) * 100.0, 1) if prs else 0.0

    lo_raw = _lo(raw_texts)
    lo_ref = _lo(ref_texts)
    lo_delta = lo_ref - lo_raw
    lo_str = f"**Lexical Overlap**: {lo_raw}% &rarr; {lo_ref}% ({lo_delta:+.1f}%)" if len(passages) >= 2 else ""

    md = (
        f"### `{cid}`\n"
        f"- **Parent**: `{pid}` | **Size**: {sz} | **Dates**: `{dmin}` .. `{dmax}` (`{td}d`)"
    )
    if lo_str:
        md += f" | {lo_str}"
    md += f"\n- **Newspapers**: `{news}`\n"
    if rel:
        md += f"- **Related episodes**: `{rel}`\n"

    dates = Counter((p.get("date") or "")[:7] for p in passages if p.get("date"))
    chart_df = pd.DataFrame(
        [{"month": m, "count": dates[m]} for m in sorted(dates.keys())]
    ) if dates else pd.DataFrame({"month": [], "count": []})

    rows = []
    for p in passages[:200]:
        row = {
            "date": p.get("date", ""),
            "newspaper": p.get("newspaper", ""),
            "ci_id": p.get("ci_id", ""),
            "text": (p.get("text") or "").replace("\n", " ")[:300],
        }
        rtxt = p.get("refined_text") or p.get("lcs_text")
        if rtxt:
            row["refined_text"] = rtxt.replace("\n", " ")[:300]
        rb = p.get("refined_begin") if "refined_begin" in p else p.get("lcs_begin")
        re_ = p.get("refined_end") if "refined_end" in p else p.get("lcs_end")
        if rb is not None or re_ is not None:
            row["refined_span"] = f"{rb or ''}:{re_ or ''}"
        rows.append(row)
    rel_choices = rel or []
    return md, chart_df, _render_alignment_html(passages, reverse_ref=reverse_ref), pd.DataFrame(rows), gr.update(choices=rel_choices, value=rel_choices[0] if rel_choices else None)


def load_cluster(bucket: str, prefix: str, partition: str, kind: str, cluster_id_query: str, newspaper_filter: str = "", reverse_ref: bool = False):
    rec = _sample_from_partition(bucket, prefix, partition, kind, cluster_id_query.strip(), newspaper_filter.strip())
    return _render_cluster(rec, reverse_ref=reverse_ref)


def compare_medoids(bucket: str, prefix: str, partition: str, current_id: str, related_id: str, reverse_ref: bool = False) -> str:
    if not current_id or not related_id:
        return "<p>Load a cluster with related episodes first.</p>"
    cur = _sample_from_partition(bucket, prefix, partition, "All", current_id.strip())
    rel = _sample_from_partition(bucket, prefix, partition, "All", related_id.strip())
    if not cur or not rel:
        return "<p>Could not load one of the episodes.</p>"
    cur_med = max((p.get("text") or "" for p in (cur.get("passages") or [])), key=len, default="")
    rel_med = max((p.get("text") or "" for p in (rel.get("passages") or [])), key=len, default="")
    return _render_alignment_html(
        [
            {"date": cur.get("min_date", ""), "newspaper": "CURRENT", "ci_id": current_id, "text": cur_med},
            {"date": rel.get("min_date", ""), "newspaper": "RELATED", "ci_id": related_id, "text": rel_med},
        ],
        reverse_ref=reverse_ref,
    )


with gr.Blocks(title="Impresso Cluster Visualizer") as demo:
    gr.Markdown("# Impresso Refined Cluster Visualizer")
    with gr.Accordion("Help: Concepts & How to Read This View", open=False):
        gr.Markdown(
            """
- **Sub-clusters (`-sub1`, `-sub2`, …)**: Large or long-lived *monster* clusters (`> 100` passages or `> 365` days) are split by 60-day temporal gaps and Louvain communities into cohesive episodes. `Parent` is the original passim cluster ID.
- **Related episodes**: Sub-clusters from the same `Parent` whose medoids still share a strong contiguous match (`>= 12` tokens), e.g. recurring ads or long-term reprints. Use **Jump to Related Episode** or **Compare Medoids** to inspect them.
- **Medoid**: The reference passage for a cluster (the longest/most complete witness), marked with a **`MEDOID`** badge.
- **Alignment colors**:
  - **Green**: Words matching the medoid word-for-word.
  - **Yellow**: OCR variants or different wording compared to the medoid.
  - **Red**: Extra words present in a passage that are not in the medoid.

```text
Original Passim Cluster (e.g. c100365, spanning years/ads)
   │
   ├─► 1. Temporal split (> 60-day gaps) + Louvain communities
   │      └─► Cohesive sub-clusters: c100365-sub1, c100365-sub2, ...
   │
   ├─► 2. Medoid alignment refinement
   │      └─► Trims noisy passage boundaries to match each sub-cluster's medoid
   │
   └─► 3. Cross-episode linking (medoid match >= 12 tokens)
          └─► Reconnects sibling episodes via related_cluster_ids
```
"""
        )
    with gr.Row():
        bucket = gr.Textbox(value=DEFAULT_BUCKET, label="S3 Bucket")
        prefix = gr.Textbox(value=DEFAULT_PREFIX, label="S3 Prefix")
        partition = gr.Dropdown(choices=[str(i) for i in range(256)], value="0", label="Bucket")
        kind = gr.Dropdown(
            choices=["All", "Monster sub-clusters", "Cross-episode linked"],
            value="Monster sub-clusters",
            label="Filter",
        )
    with gr.Row():
        cluster_id_query = gr.Textbox(value="", label="Optional Cluster / Parent ID (exact)")
        newspaper_filter = gr.Textbox(value="", label="Newspaper filter (e.g. GDL, JDG, NZZ)")
        btn = gr.Button("Load / Sample Cluster", variant="primary")

    info_md = gr.Markdown()
    with gr.Row():
        related_dd = gr.Dropdown(choices=[], label="Related Episode", interactive=True)
        jump_btn = gr.Button("Jump to Related Episode")
        compare_btn = gr.Button("Compare Medoids")
        reverse_btn = gr.Button("Reverse Alignment Reference")
    current_id_state = gr.Textbox(visible=False)
    compare_html = gr.HTML(label="Medoid Comparison")
    with gr.Accordion("Monthly passage distribution", open=False):
        plot_out = gr.BarPlot(x="month", y="count", height=180)
    align_html = gr.HTML(label="Aligned Passages")
    table_out = gr.Dataframe(wrap=True)

    btn.click(
        fn=load_cluster,
        inputs=[bucket, prefix, partition, kind, cluster_id_query, newspaper_filter],
        outputs=[info_md, plot_out, align_html, table_out, related_dd],
    ).then(
        fn=lambda md: md.split("`")[1] if "`" in md else "",
        inputs=[info_md],
        outputs=[current_id_state],
    )
    jump_btn.click(
        fn=lambda b, p, part, k, rel_id: load_cluster(b, p, part, k, rel_id or ""),
        inputs=[bucket, prefix, partition, kind, related_dd],
        outputs=[info_md, plot_out, align_html, table_out, related_dd],
    ).then(
        fn=lambda md: md.split("`")[1] if "`" in md else "",
        inputs=[info_md],
        outputs=[current_id_state],
    )
    reverse_state = gr.State(False)
    compare_btn.click(
        fn=lambda b, p, part, cid, rid, rev: compare_medoids(b, p, part, cid, rid, rev),
        inputs=[bucket, prefix, partition, current_id_state, related_dd, reverse_state],
        outputs=[compare_html],
    )
    reverse_btn.click(
        fn=lambda rev: not rev,
        inputs=[reverse_state],
        outputs=[reverse_state],
    ).then(
        fn=lambda b, p, part, cid, rid, rev: compare_medoids(b, p, part, cid, rid, rev),
        inputs=[bucket, prefix, partition, current_id_state, related_dd, reverse_state],
        outputs=[compare_html],
    ).then(
        fn=lambda b, p, part, k, cid, nf, rev: load_cluster(b, p, part, k, cid or "", nf, rev)[2],
        inputs=[bucket, prefix, partition, kind, current_id_state, newspaper_filter, reverse_state],
        outputs=[align_html],
    )


if __name__ == "__main__":
    demo.launch()
