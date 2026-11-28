"""Generate a self-contained HTML report of Before vs. After refinement examples from S3."""

import bz2
import difflib
import html
import json
import os
import re
from typing import Any, Dict, List

import boto3

BUCKET = "130-component-sandbox"
PREFIX = "textreuse/textreuse_passim_v1-0-0/results/refined"


def _s3_client():
    return boto3.client(
        "s3",
        endpoint_url=os.environ.get("SE_ENDPOINT_URL", "https://os.zhdk.cloud.switch.ch"),
        aws_access_key_id=os.environ.get("SE_ACCESS_KEY"),
        aws_secret_access_key=os.environ.get("SE_SECRET_KEY"),
    )


def _fetch_examples(bucket_idx: int, max_scan: int = 1500) -> Dict[str, List[Dict[str, Any]]]:
    s3 = _s3_client()
    key = f"{PREFIX}/refined_clusters_b{bucket_idx}-0.jsonl.bz2"
    obj = s3.get_object(Bucket=bucket_idx and BUCKET or BUCKET, Key=key)
    decomp = bz2.BZ2Decompressor()
    buf = b""
    split_examples: List[Dict[str, Any]] = []
    unsplit_examples: List[Dict[str, Any]] = []
    trim_examples: List[Dict[str, Any]] = []

    for chunk in obj["Body"].iter_chunks(chunk_size=65536):
        buf += decomp.decompress(chunk)
        while b"\n" in buf:
            line, buf = buf.split(b"\n", 1)
            if not line:
                continue
            rec = json.loads(line)
            passages = rec.get("passages") or []
            if rec.get("parent_cluster_id") and 2 <= len(passages) <= 6 and len(split_examples) < 3:
                split_examples.append(rec)
            elif not rec.get("parent_cluster_id") and 2 <= len(passages) <= 5 and len(unsplit_examples) < 3:
                unsplit_examples.append(rec)
            for p in passages:
                txt = p.get("text") or ""
                rtxt = p.get("refined_text") or p.get("lcs_text") or ""
                if rtxt and len(txt) - len(rtxt) > 30 and len(trim_examples) < 4:
                    trim_examples.append({"cluster": rec, "passage": p})
                    break
            max_scan -= 1
            if max_scan <= 0 or (len(split_examples) >= 3 and len(unsplit_examples) >= 3 and len(trim_examples) >= 4):
                return {"split": split_examples, "unsplit": unsplit_examples, "trim": trim_examples}
    return {"split": split_examples, "unsplit": unsplit_examples, "trim": trim_examples}


def _render_trim_diff(full_text: str, refined_text: str) -> str:
    pos = full_text.find(refined_text)
    if pos == -1:
        return html.escape(full_text)
    lead = full_text[:pos]
    trail = full_text[pos + len(refined_text):]
    parts = []
    if lead:
        parts.append(f'<span class="trimmed">{html.escape(lead)}</span>')
    parts.append(f'<span class="kept">{html.escape(refined_text)}</span>')
    if trail:
        parts.append(f'<span class="trimmed">{html.escape(trail)}</span>')
    return "".join(parts)


def main() -> None:
    data = _fetch_examples(bucket_idx=0, max_scan=20000)
    trim_cards = []
    for i, item in enumerate(data["trim"], 1):
        c = item["cluster"]
        p = item["passage"]
        full_text = p.get("text") or ""
        rtxt = p.get("refined_text") or p.get("lcs_text") or ""
        trim_cards.append(
            f'<div class="card">'
            f'<h3>Trimming Example {i}: <code>{html.escape(c.get("id", ""))}</code></h3>'
            f'<div class="meta">{html.escape(str(p.get("date", "")))} | {html.escape(str(p.get("newspaper", "")))} | '
            f'<code>{html.escape(str(p.get("ci_id", "")))}</code> | '
            f'Before: {len(full_text)} chars &rarr; After: {len(rtxt)} chars</div>'
            f'<div class="text">{_render_trim_diff(full_text, rtxt)}</div>'
            f'</div>'
        )

    split_cards = []
    if data["split"]:
        first_split = data["split"][0]
        p_id = first_split.get("parent_cluster_id", "")
        p_size = first_split.get("parent_cluster_size", "?")
        split_cards.append(
            f'<div class="card" style="background:#eff6ff;border-color:#bfdbfe;">'
            f'<h3>Before Refinement (Parent Monster Cluster): <code>{html.escape(str(p_id))}</code></h3>'
            f'<div class="meta">Original cluster size: <b>{p_size}</b> passages &rarr; split into temporal episodes below (each linked via <code>related_cluster_ids</code>).</div>'
            f'</div>'
        )
    for i, c in enumerate(data["split"], 1):
        passages = c.get("passages") or []
        med = max((p.get("lcs_text") or p.get("text") or "" for p in passages), key=len, default="")
        rel = c.get("related_cluster_ids") or []
        split_cards.append(
            f'<div class="card">'
            f'<h3>Episode Split Example {i}: <code>{html.escape(c.get("id", ""))}</code></h3>'
            f'<div class="meta">Parent: <code>{html.escape(str(c.get("parent_cluster_id", "")))}</code> | '
            f'Size: {len(passages)} | Dates: {html.escape(str(c.get("min_date", "")))} .. {html.escape(str(c.get("max_date", "")))} '
            f'({c.get("time_delta", 0)}d) | Related episodes: {len(rel)}</div>'
            f'<div class="text">{html.escape(med[:600])}{"..." if len(med) > 600 else ""}</div>'
            f'</div>'
        )

    unsplit_cards = []
    for i, c in enumerate(data["unsplit"], 1):
        passages = c.get("passages") or []
        dates = sorted(str(p.get("date", "")) for p in passages if p.get("date"))
        d_min = c.get("min_date") or (dates[0] if dates else "?")
        d_max = c.get("max_date") or (dates[-1] if dates else "?")
        papers = sorted({str(p.get("newspaper", "")) for p in passages if p.get("newspaper")})
        med = max((p.get("text") or "" for p in passages), key=len, default="")
        unsplit_cards.append(
            f'<div class="card">'
            f'<h3>Intact (Non-Monster) Cluster {i}: <code>{html.escape(c.get("id", ""))}</code></h3>'
            f'<div class="meta">Size: {len(passages)} | Newspapers: {", ".join(papers)} | Dates: {html.escape(str(d_min))} .. {html.escape(str(d_max))} '
            f'({c.get("time_delta", 0)}d)</div>'
            f'<div class="text">{html.escape(med[:600])}{"..." if len(med) > 600 else ""}</div>'
            f'</div>'
        )

    out_html = f"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<title>Impresso Text-Reuse Refinement: Before &amp; After Examples</title>
<style>
  body {{ font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; max-width: 1000px; margin: 32px auto; padding: 0 16px; color: #1a202c; background: #f8fafc; }}
  h1, h2 {{ color: #1e293b; }}
  .legend {{ background: #fff; border: 1px solid #cbd5e1; padding: 10px 14px; border-radius: 6px; margin-bottom: 20px; font-size: 14px; }}
  .card {{ background: #fff; border: 1px solid #e2e8f0; border-radius: 8px; padding: 16px; margin-bottom: 16px; box-shadow: 0 1px 2px rgba(0,0,0,0.04); }}
  .meta {{ font-size: 13px; color: #475569; margin-bottom: 10px; }}
  .text {{ font-family: ui-monospace, SFMono-Regular, Menlo, monospace; font-size: 13px; line-height: 1.55; white-space: pre-wrap; }}
  .kept {{ background: #dcfce7; padding: 1px 2px; border-radius: 2px; }}
  .trimmed {{ background: #fee2e2; color: #991b1b; text-decoration: line-through; padding: 1px 2px; border-radius: 2px; }}
</style>
</head>
<body>
<h1>Impresso Text-Reuse Refinement: Before &amp; After Examples</h1>
<div class="legend">
  <b>Legend:</b> <span class="kept">Kept (refined_text)</span> &nbsp; <span class="trimmed">Trimmed leading/trailing noise</span>
</div>
<h2>1. Passage Boundary Trimming (Before vs. After)</h2>
{"".join(trim_cards) or "<p>No trimming examples found in scan.</p>"}
<h2>2. Monster-Cluster Episode Splitting</h2>
{"".join(split_cards) or "<p>No split examples found in scan.</p>"}
<h2>3. Intact (Non-Monster) Clusters</h2>
{"".join(unsplit_cards) or "<p>No unsplit examples found in scan.</p>"}
</body>
</html>"""

    out_path = "before_after_examples.html"
    with open(out_path, "w", encoding="utf-8") as f:
        f.write(out_html)
    print(f"Wrote {out_path} ({len(data['trim'])} trim, {len(data['split'])} split examples)")


if __name__ == "__main__":
    main()
