# Text-Reuse Cluster & Passage Refinement — Summary

This document summarizes the post-hoc refinement of the `impresso` historical newspaper text-reuse corpus (`textreuse_passim_v1-0-0`), the final **45-day Strict Episodic Model**, and the full-corpus results across all 256 buckets.

For full algorithmic details see [`CLUSTER_REFINEMENT_README.md`](CLUSTER_REFINEMENT_README.md); for operational commands see [`HOWTO.md`](HOWTO.md).

---

## 1. Problem & Goal

Raw `passim` text-reuse clusters suffer from two structural issues at corpus scale (200+ years, noisy OCR):

1. **Transitive drift ("monster" clusters)**: recurring administrative, legal, or seasonal formulas chain unrelated articles across decades (e.g., `c307`: 42,220 passages spanning 141 years).
2. **Coarse passage boundaries**: passim windows often bleed into adjacent headlines or paragraphs, while strict exact-match trimming breaks at the first OCR typo.

The refinement separates **two distinct historical phenomena**:

- **Episodic (synchronic) text reuse**: cross-newspaper circulation within a single news wave (consecutive passages separated by **≤ 45 days**).
- **Long-term (diachronic) text reuse**: recurrences separated by **> 45 days** (reprints, anniversaries, recurring annual formulas), represented as explicit **cross-episode links** (`related_cluster_ids`) rather than merged into one giant cluster.

---

## 2. Final Refinement Method (45-Day Strict Episodic Model)

Implemented as a **unified single-stage pipeline** in [`scripts/postprocess_passim.py`](scripts/postprocess_passim.py) (reusing [`scripts/post_hoc_clustering.py`](scripts/post_hoc_clustering.py), [`scripts/alignment_refinement.py`](scripts/alignment_refinement.py), and [`scripts/link_cross_episode_clusters.py`](scripts/link_cross_episode_clusters.py)):

1. **Stage 1 — Bucketing raw passim output** (`--stage=bucket`): reads raw passim `out.json/` (`4,323` files, preserving `pages`/bounding-box `coords`) and partitions passages into 256 `crc32(cluster_id)` Parquet buckets on S3.
2. **Stage 2 — Unified 45-day temporal splitting + Louvain + medoid trimming** (`--stage=refine`):
   - Any cluster with `time_delta > 45` days or `cluster_size > 100` is split at gaps `> 45` days into temporal episodes, then partitioned by deterministic Louvain communities on a `\w+` $k$-mer-indexed contiguous-match graph (`min_tokens=6`, with deterministic sampling and recursive reclustering of unmatched passages for episodes `> 500` passages).
   - Tight single-episode clusters (`time_delta <= 45` and `cluster_size <= 100`) stay intact.
   - **Cross-episode diachronic linking & noise removal**: sub-clusters from the same parent whose medoids share **≥ 12 contiguous tokens** are linked via `related_cluster_ids`, `related_cluster_overlaps` (longest exact run), and `related_cluster_spans` (`{"begin", "end", "text"}` in each episode's medoid). **Unlinked singletons** (`cluster_size == 1` with no `related_cluster_ids`) are dropped as drift/boilerplate noise; **linked singletons** are retained and trimmed against their strongest linked partner's medoid (`min_anchor_tokens=6`) to exclude unrelated surrounding text.
   - **Coverage-medoid two-phase OCR-tolerant passage trimming**: selects the cluster medoid by **token coverage/containment**, tokenizes with offset-preserving de-hyphenation (`[-¬]+\s+`), aligns each passage using length-weighted collinear exact anchors disjoint in both passages (Phase 1) + local bipartite fuzzy OCR recovery with Smith-Waterman cumulative edge scoring (`+2` content word, `+1` short word, `-2` unmatched; Phase 2), snaps boundaries over attached punctuation, and stores tight reuse offsets in `lcs_begin`, `lcs_end`, and `lcs_text`.
3. **Stage 3 — Document-cluster index & passage enrichment** (`--stage=index`): builds `tr_doc_cluster_index` in parallel and stream-enriches all 256 `tr_passages` shards with `connected_clusters` and `n_connected_clusters`.

### Output Data Model (`unified_v1`)

All outputs preserve full backward compatibility with `impresso-pyindexing`:

- **`tr_clusters/tr_clusters_b<0..255>.jsonl.bz2`**: keeps `id`, `min_date`, `max_date`, `cluster_size`, `time_delta`, `newspapers`, `passages`, `doc_ids`, `lexical_overlap`; adds `parent_cluster_id`, `parent_cluster_size`, `related_cluster_ids`, `related_cluster_overlaps` (`{partner_id: longest_exact_run_words}`), and `related_cluster_spans` (`{partner_id: {"begin", "end", "text"}}`).
- **`tr_passages/tr_passages_b<0..255>.jsonl.bz2`**: preserves the unmodified raw passim window (`begin`, `end`, `text`, `pages`/`coords`, `connected_clusters`, `n_connected_clusters`) and adds the trimmed core in the same character coordinate space: `lcs_begin`, `lcs_end`, `lcs_text`, and `lcs_token_count` (so head margin = `text[0 : lcs_begin - begin]`, core = `lcs_text`, tail margin = `text[lcs_end - begin :]`).
- **`tr_doc_cluster_index/tr_doc_cluster_index-0000.jsonl.bz2`**: `{"docid", "clusters", "title_year"}`.

---

## 3. Impact on Passage Trimming (Old vs. New Alignment)

Measured on a 500-cluster sample (1,226 passages) from bucket 0:

| Metric | Old Single-Span Trimming | New Two-Phase OCR-Tolerant Trimming |
| :--- | ---: | ---: |
| Passages trimmed (> 5 chars) | 55.0% (674 / 1,226) | **19.8%** (243 / 1,226) |
| Median text removed (when trimmed) | 84.2% | **2.7%** |
| Mean text removed (when trimmed) | 78.7% | **5.7%** |

The new alignment eliminates catastrophic over-trimming at OCR typos and trims only genuine margin/headline bleed.

---

## 4. Full-Corpus Results (All 256 Buckets)

### 4.1 Unified Single-Stage Run (`unified_v1`, Raw `out.json/` → Solr-Ready)

Executed end-to-end on a 30-CPU server (`s3://130-component-sandbox/textreuse/textreuse_passim_v1-0-0/unified_v1/`) in **~1h 53m** total wall-clock time (0 errors across all 256 buckets):

| Stage | Duration | Result |
| :--- | :--- | :--- |
| **Stage 1 — Bucket** (`--stage=bucket`, 24 workers) | ~3 min | 4,323 raw `out.json` files → 256 Parquet buckets (preserving `pages`/`coords`) |
| **Stage 2 — Refine** (`--stage=refine`, 28 workers) | 1h 41m | **9,655,782** clusters, **21,739,484** passages (`tr_clusters/`, `tr_passages/`) |
| **Stage 3 — Index & Enrich** (`--stage=index`, 24 workers) | 9m 26s | **10,428,077** doc-cluster index records + all 256 passage shards enriched with `connected_clusters` |

*(Slight count reduction vs. `refined_v3_45d` below reflects the correctness fixes: recursive reclustering of unmatched passages in `>500` episodes, `\w+` k-mer candidate tokenization, disjoint anchor chaining in both passages, and terminal-row anchor flushing.)*

### 4.2 Detailed Comparison (`refined_v2` vs. `refined_v3_45d`)

Computed across all 256 buckets (`s3://130-component-sandbox/textreuse/textreuse_passim_v1-0-0/results/refined_v3_45d/`) with `scripts/compute_refined_stats.py`, compared against the earlier 365-day-gate / 60-day-gap run (`refined_v2`):

| Metric | `refined_v2` (365d gate / 60d gap) | `refined_v3_45d` (Strict 45d) | Change |
| :--- | ---: | ---: | ---: |
| **Output clusters** | 10,402,152 | **9,723,321** | −678,831 (−6.5%) |
| — Intact (unsplit) clusters | 7,690,022 | **7,252,842** | −437,180 |
| — Sub-clusters | 2,712,130 | **2,470,479** | −241,651 |
| **Singleton sub-clusters** | 2,110,663 *(linked + unlinked)* | **1,649,776** *(all linked)* | **−460,887 (−21.8%)** |
| **Total passages** | 23,480,319 | **22,234,818** | **−1,245,501 (−5.3% noise dropped)** |
| **Mean `time_delta` (days)** | 10.44 | **3.20** | **−69% tighter** |
| **Max `time_delta` (days)** | 20,555 | **16,052** | −4,503 |
| **Cluster size** (min / mean / max) | 1 / 2.26 / 8,114 | **1 / 2.29 / 10,201** | — |
| **Distinct newspapers** | — | **130** | Top: `EXP` (3.10M), `IMP` (2.90M), `JDG` (2.54M), `GDL` (2.37M), `LLE` (2.01M) |

---

## 5. Concrete Examples (`refined_v3_45d`, Bucket 0)

- **Intact episodic cluster + gentle trimming** (`tr-all-v1-24-c103079293687`, `size=5`, `time_delta=1d`, `EXP` 1913-08-23):
  - `432 → 407 chars`: strips `'ETATS-UNIS '` at the head and `' leurs biens.\n'` at the tail while preserving the full wire dispatch.
- **32-year reprint as linked diachronic episodes** (`tr-all-v1-24-c101685`):
  - A serialized *feuilleton* excerpt published on `1985-04-23` (`sub1`) and reprinted on `2017-06-09` (`sub2`), cleanly separated and linked with a **31-token** verified match.
- **Monster cluster decomposed into 45-day episodes** (`tr-all-v1-24-c143190`, `orig size=102`):
  - Produces **60** kept sub-clusters (27 multi-passage episodes + 33 linked diachronic singletons; unlinked noise dropped), each spanning a tight window (`19d–112d` with no internal gap > 45d) and linked across years (`38–58` cross-episode links).

---

## 6. Interactive Inspection & Next Steps

- **Browse interactively**:
  ```bash
  set -a && source .env && set +a
  PYTHONPATH=. .venv/bin/python scripts/app_cluster_viz.py
  ```
  Opens at `http://127.0.0.1:7860`, pointed at `s3://130-component-sandbox/textreuse/textreuse_passim_v1-0-0/results/refined_v3_45d/`.
- **Next step — `impresso-pyindexing` handoff**:
  `unified_v1` already emits indexer-compatible `tr_clusters/`, `tr_passages/` (with `pages`/`coords`, `lcs_*`, and `connected_clusters`), and `tr_doc_cluster_index/`. Confirm with the indexing team whether `tr_passages` can remain bucketed (`tr_passages_b<k>.jsonl.bz2`) or needs per-`<NP>/<YYYY>` regrouping before promoting to production S3.
