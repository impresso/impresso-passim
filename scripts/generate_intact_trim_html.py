"""Generate a rich, interactive HTML report showcasing passage trimming within INTACT clusters."""

import bz2
import html
import json
import os
import re
from typing import Any, Dict, List

import boto3
from scripts.alignment_refinement import refine_cluster_passages_with_medoid

BUCKET = "130-component-sandbox"
KEY = "textreuse/textreuse_passim_v1-0-0/results/refined/refined_clusters_b0-0.jsonl.bz2"

CLUSTER_ARCHETYPES = {
    "tr-all-v1-24-c100094": {
        "title": "Family Obituary with Corrupted OCR Lines",
        "archetype": "High-Noise Preservation",
        "note": "A family death notice published in GDL and JDG. Demonstrates that severe OCR noise in names and addresses is preserved without false-positive over-trimming, while trailing punctuation is naturally absorbed.",
    },
    "tr-all-v1-24-c100139": {
        "title": "Nordic Ski 50km Race Ranking (6 Newspapers)",
        "archetype": "Asymmetric Edition Trimming",
        "note": "Six newspapers printed this ski ranking. Coverage medoid (IMP) preserves ranks 1–20 across full editions (EXP, FZG, IMP) without truncation, while stripping extraneous 'CLASSEMENT' titles. Shorter editions (GDL, JDG, LLE, ranks 1–15) remain clean.",
    },
    "tr-all-v1-24-c100617": {
        "title": "National Volleyball Match Reports",
        "archetype": "Long Verbatim Multi-Match Dispatch",
        "note": "A 3,800-character multi-game sports roundup. Collinear anchor weighting prevents the algorithm from truncating late-stage sets, keeping the full document body intact.",
    },
    "tr-all-v1-24-c100991": {
        "title": "G8 Summit Aubonne Investigation",
        "archetype": "Verbatim Syndicated News Wire",
        "note": "Near-verbatim (96.2% lexical overlap) syndicated news item across EXP and IMP. Illustrates zero-loss alignment with no margin noise.",
    },
    "tr-all-v1-24-c101574": {
        "title": "Tunis Military Tribunal Mutiny Case",
        "archetype": "Headline Bleeding Stripping",
        "note": "Passim caught 38 characters of a preceding crime headline in LLE ('nour tentative d assassinat un détenu'). Boundary refinement cleanly trims this extraneous prefix while keeping all 1,809 characters of the actual tribunal dispatch.",
    },
    "tr-all-v1-24-c103079224291": {
        "title": "Fête Fédérale de Chant / Verdi Requiem (Lucerne)",
        "archetype": "Abridged vs. Extended Editions",
        "note": "EXP and IMP carry the full ~1,200 character concert report with jury list, while GDL printed an abridged half-column version. Coverage medoid aligns GDL to the shared portion without truncating the full versions.",
    },
}


def _s3_client():
    return boto3.client(
        "s3",
        endpoint_url=os.environ.get("SE_ENDPOINT_URL", "https://os.zhdk.cloud.switch.ch"),
        aws_access_key_id=os.environ.get("SE_ACCESS_KEY"),
        aws_secret_access_key=os.environ.get("SE_SECRET_KEY"),
    )


def _render_passage_trim(full_text: str, kept_text: str) -> tuple[str, int]:
    if not kept_text or kept_text not in full_text:
        return html.escape(full_text), 0
    pos = full_text.find(kept_text)
    lead = full_text[:pos]
    trail = full_text[pos + len(kept_text):]

    # Absorb trivial margins (only whitespace and punctuation, <= 3 chars)
    if lead and not re.search(r"\w", lead) and len(lead.strip()) <= 3:
        kept_text = lead + kept_text
        lead = ""
    if trail and not re.search(r"\w", trail) and len(trail.strip()) <= 3:
        kept_text = kept_text + trail
        trail = ""

    actual_trimmed = len(lead) + len(trail)
    parts = []
    if lead:
        parts.append(
            f'<span class="trimmed" title="Trimmed leading text: {len(lead)} chars">'
            f'<span class="trim-tag">&larr; TRIMMED HEAD</span>{html.escape(lead)}</span>'
        )
    parts.append(f'<span class="kept">{html.escape(kept_text)}</span>')
    if trail:
        parts.append(
            f'<span class="trimmed" title="Trimmed trailing text: {len(trail)} chars">'
            f'{html.escape(trail)}<span class="trim-tag">TRIMMED TAIL &rarr;</span></span>'
        )
    return "".join(parts), actual_trimmed


def find_intact_trimming_clusters() -> List[Dict[str, Any]]:
    s3 = _s3_client()
    resp = s3.get_object(Bucket=BUCKET, Key=KEY)
    decomp = bz2.BZ2Decompressor()
    buf = b""
    results = {}
    target_ids = list(CLUSTER_ARCHETYPES.keys())

    for chunk in resp["Body"].iter_chunks(65536):
        buf += decomp.decompress(chunk)
        while b"\n" in buf:
            line, buf = buf.split(b"\n", 1)
            if not line:
                continue
            rec = json.loads(line)
            cid = rec.get("id")
            if cid in target_ids and cid not in results:
                results[cid] = rec
                if len(results) >= len(target_ids):
                    return [results[k] for k in target_ids if k in results]
    return [results[k] for k in target_ids if k in results]


def _calc_lexical_overlap(texts: List[str]) -> float:
    token_sets = [
        set(re.sub(r'[().,;:!0-9"{}\][»«]', "", t).lower().split())
        for t in texts
    ]
    token_sets = [ts for ts in token_sets if len(ts) > 0]
    n = len(token_sets)
    if n <= 1:
        return 100.0 if n == 1 else 0.0
    total_sim = 0.0
    total_pairs = 0
    for i in range(n):
        for j in range(i + 1, n):
            u = len(token_sets[i] | token_sets[j])
            if u > 0:
                total_sim += len(token_sets[i] & token_sets[j]) / u
                total_pairs += 1
    return round((total_sim / total_pairs) * 100.0, 1) if total_pairs else 0.0


def build_report() -> None:
    clusters = find_intact_trimming_clusters()

    cluster_sections = []
    toc_rows = []

    for idx, c in enumerate(clusters, 1):
        cid = c.get("id")
        meta_info = CLUSTER_ARCHETYPES.get(cid, {
            "title": f"Cluster {cid}",
            "archetype": "General Reuse Event",
            "note": "Retained as a cohesive reuse event.",
        })

        # Apply coverage medoid alignment
        passages = refine_cluster_passages_with_medoid(c.get("passages", []))
        raw_texts = [p.get("text") or "" for p in passages]
        refined_texts = [p.get("lcs_text") or p.get("text") or "" for p in passages]
        lo_before = _calc_lexical_overlap(raw_texts)
        lo_after = _calc_lexical_overlap(refined_texts)
        lo_delta = lo_after - lo_before

        dates = sorted(str(p.get("date", "")) for p in passages if p.get("date"))
        d_min = dates[0] if dates else "?"
        d_max = dates[-1] if dates else "?"
        time_delta = c.get("time_delta", 0)
        day_str = f"{time_delta} day" if time_delta == 1 else f"{time_delta} days"

        # Identify medoid (longest refined text)
        medoid_idx = max(range(len(passages)), key=lambda i: len(passages[i].get("lcs_text") or ""))

        # Put MEDOID passage first in display order
        sorted_indices = [medoid_idx] + [i for i in range(len(passages)) if i != medoid_idx]

        total_trimmed_chars = 0
        passage_cards = []
        for p_idx in sorted_indices:
            p = passages[p_idx]
            is_medoid = (p_idx == medoid_idx)
            raw_text = p.get("text") or ""
            kept_text = p.get("lcs_text") or p.get("refined_text") or raw_text
            rendered_html, actual_trimmed = _render_passage_trim(raw_text, kept_text)
            total_trimmed_chars += actual_trimmed

            ci_id = p.get("ci_id") or p.get("id") or ""
            paper = p.get("newspaper") or ""
            date = p.get("date") or ""

            # Impresso Web App deep link
            app_link = f'<a class="app-link" href="https://dev.impresso-project.ch/app/article/{html.escape(ci_id)}" target="_blank" title="View article on Impresso">{html.escape(ci_id)} &#x2197;</a>' if ci_id else ""

            badge = '<span class="badge medoid">REFERENCE MEDOID</span>' if is_medoid else '<span class="badge passage">PASSAGE</span>'
            trim_badge = (
                f'<span class="stat trimmed-stat">&minus;{actual_trimmed} chars trimmed</span> '
                f'<span class="stat-detail">({len(raw_text)} &rarr; {len(raw_text) - actual_trimmed})</span>'
            ) if actual_trimmed > 0 else f'<span class="stat exact-stat">&check; Kept full {len(raw_text)} chars</span>'

            # Collapsible toggle for passages > 1400 chars
            is_long = len(raw_text) > 1400
            collapsible_cls = "is-long-passage collapsed" if is_long else ""
            toggle_btn = f'<button class="collapse-btn" onclick="togglePassage(this)">Expand full passage ({len(raw_text)} chars) &darr;</button>' if is_long else ""

            passage_cards.append(f"""
            <div class="passage-card {'is-medoid' if is_medoid else ''} {collapsible_cls}">
              <div class="passage-header">
                <div class="passage-info">
                  {badge}
                  <strong class="paper-tag">{html.escape(str(paper))}</strong>
                  <span class="date-tag">{html.escape(str(date))}</span>
                  {app_link}
                </div>
                <div>{trim_badge}</div>
              </div>
              <div class="passage-body">{rendered_html}</div>
              {toggle_btn}
            </div>
            """)

        has_trimming = total_trimmed_chars > 0
        trim_indicator = f'<span class="tag-has-trim">&minus;{total_trimmed_chars} chars</span>' if has_trimming else '<span class="tag-no-trim">Full exact</span>'

        # TOC Entry
        toc_rows.append(f"""
        <tr>
          <td><a href="#cluster-{idx}" class="toc-link">#{idx} <code>{html.escape(str(cid))}</code></a></td>
          <td><strong>{html.escape(meta_info['archetype'])}</strong></td>
          <td>{len(passages)} passages</td>
          <td>{html.escape(str(d_min))} &ndash; {html.escape(str(d_max))} ({day_str})</td>
          <td><code>{lo_before}% &rarr; {lo_after}% ({lo_delta:+.1f}%)</code></td>
          <td>{trim_indicator}</td>
        </tr>
        """)

        cluster_sections.append(f"""
        <div class="cluster-card" id="cluster-{idx}" data-has-trim="{str(has_trimming).lower()}">
          <div class="cluster-header">
            <div class="cluster-title-row">
              <div>
                <span class="cluster-num">Cluster #{idx}</span>
                <h2>{html.escape(meta_info['title'])} &bull; <code>{html.escape(str(cid))}</code></h2>
              </div>
              <div class="cluster-lo-badge">
                <span class="lo-label">LEXICAL OVERLAP</span>
                <span class="lo-vals">{lo_before}% &rarr; <b>{lo_after}%</b></span>
                <span class="lo-delta { 'positive' if lo_delta > 0 else '' }">({lo_delta:+.1f}%)</span>
              </div>
            </div>
            <div class="cluster-meta">
              <span class="badge intact">INTACT CLUSTER (Not Split)</span> &bull;
              <span class="archetype-badge">{html.escape(meta_info['archetype'])}</span> &bull;
              <strong>Passages:</strong> {len(passages)} &bull;
              <strong>Date Range:</strong> {html.escape(str(d_min))} &ndash; {html.escape(str(d_max))} ({day_str})
            </div>
          </div>
          <div class="cluster-description">
            <strong>What this case demonstrates:</strong> {html.escape(meta_info['note'])}
          </div>
          <div class="passages-container">
            {"".join(passage_cards)}
          </div>
        </div>
        """)

    out_html = f"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Passage Boundary Trimming in Intact (Kept) Clusters</title>
<style>
  :root {{
    --bg-page: #0b1120;
    --bg-card: #1e293b;
    --bg-inner: #0f172a;
    --border: #334155;
    --text-primary: #f8fafc;
    --text-secondary: #cbd5e1;
    --text-muted: #94a3b8;
    --red-trimmed-bg: rgba(239, 68, 68, 0.22);
    --red-trimmed-border: #ef4444;
    --red-trimmed-text: #fca5a5;
    --accent: #38bdf8;
  }}
  * {{ box-sizing: border-box; }}
  body {{
    font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, "Helvetica Neue", Arial, sans-serif;
    background: var(--bg-page);
    color: var(--text-primary);
    line-height: 1.5;
    margin: 0;
    padding: 32px 24px;
  }}
  .container {{
    max-width: 1200px;
    margin: 0 auto;
  }}
  header {{
    margin-bottom: 28px;
    border-bottom: 1px solid var(--border);
    padding-bottom: 20px;
  }}
  h1 {{
    font-size: 26px;
    margin: 0 0 8px 0;
    color: #fff;
    letter-spacing: -0.01em;
  }}
  .subtitle {{
    color: var(--text-secondary);
    font-size: 14.5px;
    line-height: 1.6;
    max-width: 950px;
  }}
  
  /* Quick Jump Table */
  .toc-box {{
    background: var(--bg-card);
    border: 1px solid var(--border);
    border-radius: 8px;
    padding: 16px 20px;
    margin-bottom: 28px;
  }}
  .toc-title-row {{
    display: flex;
    justify-content: space-between;
    align-items: center;
    margin-bottom: 12px;
  }}
  .toc-title {{
    font-size: 15px;
    font-weight: 600;
    color: var(--accent);
  }}
  .filter-group {{
    font-size: 13px;
    color: var(--text-secondary);
    display: flex;
    gap: 16px;
  }}
  .filter-group label {{
    cursor: pointer;
    user-select: none;
    display: inline-flex;
    align-items: center;
    gap: 6px;
  }}
  table.toc-table {{
    width: 100%;
    border-collapse: collapse;
    font-size: 13px;
    text-align: left;
  }}
  table.toc-table th {{
    color: var(--text-muted);
    font-weight: 500;
    padding: 6px 10px;
    border-bottom: 1px solid var(--border);
  }}
  table.toc-table td {{
    padding: 8px 10px;
    border-bottom: 1px solid rgba(255, 255, 255, 0.04);
  }}
  .toc-link {{
    color: var(--accent);
    text-decoration: none;
    font-weight: 500;
  }}
  .toc-link:hover {{
    text-decoration: underline;
  }}
  .tag-has-trim {{
    background: rgba(239, 68, 68, 0.2);
    color: #fca5a5;
    padding: 2px 7px;
    border-radius: 4px;
    font-size: 11px;
    font-weight: 600;
  }}
  .tag-no-trim {{
    background: rgba(34, 197, 94, 0.15);
    color: #86efac;
    padding: 2px 7px;
    border-radius: 4px;
    font-size: 11px;
  }}

  /* Legend */
  .legend-box {{
    background: var(--bg-card);
    border: 1px solid var(--border);
    border-radius: 8px;
    padding: 12px 18px;
    margin-bottom: 32px;
    display: flex;
    flex-wrap: wrap;
    gap: 20px;
    align-items: center;
    font-size: 13px;
  }}
  .legend-item {{
    display: inline-flex;
    align-items: center;
    gap: 8px;
  }}
  .legend-swatch {{
    padding: 2px 8px;
    border-radius: 4px;
    font-size: 12px;
    font-weight: 500;
  }}
  .swatch-kept {{
    background: #1e293b;
    color: #f8fafc;
    border: 1px solid #475569;
  }}
  .swatch-trimmed {{
    background: var(--red-trimmed-bg);
    color: var(--red-trimmed-text);
    text-decoration: line-through;
    border: 1px solid var(--red-trimmed-border);
  }}

  /* Cluster Card */
  .cluster-card {{
    background: var(--bg-card);
    border: 1px solid var(--border);
    border-radius: 10px;
    margin-bottom: 36px;
    overflow: hidden;
  }}
  .cluster-header {{
    padding: 18px 22px;
    background: rgba(255, 255, 255, 0.02);
    border-bottom: 1px solid var(--border);
  }}
  .cluster-title-row {{
    display: flex;
    justify-content: space-between;
    align-items: flex-start;
    gap: 16px;
    margin-bottom: 8px;
  }}
  .cluster-num {{
    display: block;
    font-size: 11px;
    font-weight: 700;
    text-transform: uppercase;
    color: var(--accent);
    margin-bottom: 2px;
    letter-spacing: 0.05em;
  }}
  .cluster-title-row h2 {{
    font-size: 18px;
    margin: 0;
    color: #fff;
  }}
  .cluster-title-row h2 code {{
    font-size: 14px;
    color: var(--accent);
    font-weight: normal;
  }}
  .cluster-lo-badge {{
    background: #1e3a8a;
    border: 1px solid #2563eb;
    border-radius: 6px;
    padding: 6px 12px;
    text-align: right;
    white-space: nowrap;
  }}
  .lo-label {{
    display: block;
    font-size: 9.5px;
    font-weight: 700;
    color: #93c5fd;
    letter-spacing: 0.05em;
  }}
  .lo-vals {{
    font-size: 14px;
    color: #fff;
  }}
  .lo-delta {{
    font-size: 12px;
    color: #93c5fd;
  }}
  .lo-delta.positive {{
    color: #86efac;
    font-weight: 600;
  }}
  .cluster-meta {{
    font-size: 13px;
    color: var(--text-muted);
  }}
  .archetype-badge {{
    background: #334155;
    color: #e2e8f0;
    padding: 2px 8px;
    border-radius: 4px;
    font-size: 11px;
    font-weight: 600;
  }}
  .cluster-description {{
    padding: 14px 22px;
    font-size: 13.5px;
    color: #e2e8f0;
    background: rgba(56, 189, 248, 0.05);
    border-bottom: 1px solid var(--border);
    line-height: 1.6;
  }}

  /* Passages Container: Responsive 2-column Grid */
  .passages-container {{
    padding: 20px;
    display: grid;
    grid-template-columns: repeat(auto-fit, minmax(520px, 1fr));
    gap: 16px;
  }}
  @media (max-width: 600px) {{
    .passages-container {{
      grid-template-columns: 1fr;
    }}
  }}

  .passage-card {{
    background: var(--bg-inner);
    border: 1px solid var(--border);
    border-radius: 8px;
    padding: 14px 16px;
    display: flex;
    flex-direction: column;
    position: relative;
  }}
  .passage-card.is-medoid {{
    border-color: #0284c7;
    border-width: 1.5px;
    background: #0d1e38;
  }}
  .passage-header {{
    display: flex;
    justify-content: space-between;
    align-items: flex-start;
    gap: 8px;
    font-size: 12.5px;
    margin-bottom: 12px;
    padding-bottom: 10px;
    border-bottom: 1px solid rgba(255, 255, 255, 0.07);
  }}
  .passage-info {{
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: 8px;
  }}
  .paper-tag {{
    color: #fff;
    font-size: 13px;
  }}
  .date-tag {{
    color: var(--text-muted);
    font-size: 12px;
  }}
  .app-link {{
    color: var(--accent);
    text-decoration: none;
    font-size: 11px;
    background: rgba(56, 189, 248, 0.1);
    border: 1px solid rgba(56, 189, 248, 0.3);
    padding: 1px 6px;
    border-radius: 4px;
  }}
  .app-link:hover {{
    background: rgba(56, 189, 248, 0.2);
    text-decoration: underline;
  }}
  .badge {{
    display: inline-block;
    padding: 2px 7px;
    border-radius: 4px;
    font-size: 10px;
    font-weight: 700;
    letter-spacing: 0.03em;
    text-transform: uppercase;
  }}
  .badge.medoid {{
    background: #0284c7;
    color: #fff;
  }}
  .badge.passage {{
    background: #334155;
    color: #cbd5e1;
  }}
  .badge.intact {{
    background: #065f46;
    color: #a7f3d0;
  }}
  .stat {{
    font-size: 12px;
    font-weight: 600;
  }}
  .stat-detail {{
    font-size: 11px;
    color: var(--text-muted);
    font-weight: normal;
  }}
  .trimmed-stat {{
    color: #f87171;
  }}
  .exact-stat {{
    color: #4ade80;
  }}

  /* Passage Body & Trimming */
  .passage-body {{
    font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace;
    font-size: 12px;
    line-height: 1.6;
    white-space: pre-wrap;
    word-break: break-word;
    color: #f1f5f9;
  }}
  .kept {{
    /* Clean readable text without solid blinding green blocks */
    color: #f8fafc;
  }}
  .trimmed {{
    background: var(--red-trimmed-bg);
    color: var(--red-trimmed-text);
    border-bottom: 2px dashed var(--red-trimmed-border);
    padding: 2px 4px;
    border-radius: 3px;
    display: inline;
  }}
  .trim-tag {{
    display: inline-block;
    font-size: 9px;
    font-weight: 800;
    letter-spacing: 0.05em;
    background: #dc2626;
    color: #fff;
    padding: 0 4px;
    border-radius: 2px;
    margin: 0 4px;
    vertical-align: baseline;
    text-decoration: none;
  }}

  /* Long passage collapse */
  .is-long-passage.collapsed .passage-body {{
    max-height: 380px;
    overflow: hidden;
    position: relative;
    mask-image: linear-gradient(to bottom, black 65%, transparent 100%);
    -webkit-mask-image: linear-gradient(to bottom, black 65%, transparent 100%);
  }}
  .collapse-btn {{
    margin-top: 10px;
    background: rgba(255, 255, 255, 0.06);
    border: 1px solid var(--border);
    color: var(--accent);
    padding: 6px 12px;
    border-radius: 5px;
    font-size: 11.5px;
    cursor: pointer;
    text-align: center;
    width: 100%;
    transition: background 0.15s;
  }}
  .collapse-btn:hover {{
    background: rgba(255, 255, 255, 0.12);
  }}
</style>
</head>
<body>
<div class="container">
  <header>
    <h1>Passage Boundary Trimming in Intact (Kept) Clusters</h1>
    <div class="subtitle">
      These examples show text reuse clusters that were <strong>retained as cohesive reuse events</strong> (not split into episodes).
      Passages are aligned against a <strong>Coverage Medoid</strong> using two-phase collinear alignment with OCR gap bridging.
      Trivial terminal punctuation is absorbed, and extraneous margin content (surrounding headlines, adjacent articles, sports banners) is trimmed.
    </div>
  </header>

  <!-- Quick Jump Table of Contents -->
  <div class="toc-box">
    <div class="toc-title-row">
      <div class="toc-title">&equiv; Cluster Overview &amp; Quick Jump</div>
      <div class="filter-group">
        <label><input type="checkbox" id="filter-trim" onchange="toggleFilter(this)"> Show only clusters with trimming</label>
      </div>
    </div>
    <table class="toc-table">
      <thead>
        <tr>
          <th>Cluster</th>
          <th>Archetype</th>
          <th>Passages</th>
          <th>Date Range</th>
          <th>Lexical Overlap</th>
          <th>Trim Status</th>
        </tr>
      </thead>
      <tbody>
        {"".join(toc_rows)}
      </tbody>
    </table>
  </div>

  <div class="legend-box">
    <strong>Legend:</strong>
    <div class="legend-item">
      <span class="legend-swatch swatch-kept">Clean Text</span>
      <span>Shared reuse core aligned against medoid</span>
    </div>
    <div class="legend-item">
      <span class="legend-swatch swatch-trimmed">Red Highlight &bull; Dashed Underline</span>
      <span>Extraneous context trimmed from raw passage boundaries</span>
    </div>
    <div class="legend-item">
      <span class="badge medoid">REFERENCE MEDOID</span>
      <span>Selected via maximum token coverage across the cluster</span>
    </div>
  </div>

  {"".join(cluster_sections)}
</div>

<script>
function togglePassage(btn) {{
  const card = btn.closest('.passage-card');
  if (card.classList.contains('collapsed')) {{
    card.classList.remove('collapsed');
    btn.innerHTML = 'Collapse passage &uarr;';
  }} else {{
    card.classList.add('collapsed');
    btn.innerHTML = 'Expand full passage &darr;';
  }}
}}

function toggleFilter(checkbox) {{
  const cards = document.querySelectorAll('.cluster-card');
  cards.forEach(card => {{
    if (checkbox.checked) {{
      card.style.display = (card.dataset.hasTrim === 'true') ? 'block' : 'none';
    }} else {{
      card.style.display = 'block';
    }}
  }});
}}
</script>
</body>
</html>"""

    out_path = "intact_cluster_trimming_examples.html"
    with open(out_path, "w", encoding="utf-8") as f:
        f.write(out_html)
    print(f"Wrote {out_path} with {len(clusters)} intact cluster examples")


if __name__ == "__main__":
    build_report()
