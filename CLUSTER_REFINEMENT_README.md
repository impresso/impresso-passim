# Text Reuse Cluster & Passage Alignment Refinement

This document provides a comprehensive technical and methodological guide to the cluster decomposition and passage alignment refinement algorithms implemented in `impresso-passim`.

---

## Research-Oriented Summary

Historical newspapers frequently reproduced material from other publications. Identifying these instances of text reuse helps researchers investigate how information circulated, how stories changed as they were republished, and how older texts reappeared in later historical contexts.

However, automatically detecting text reuse in large newspaper collections presents several challenges. Unrelated articles may be grouped together because they contain recurring expressions, while genuinely related texts may be difficult to match because of differences in wording, formatting, or errors introduced during digitization.

The methods described in this document address these problems by improving how reused newspaper passages are grouped, compared, and connected.

The approach distinguishes three aspects of text reuse:

1. **Contemporary circulation**: Identifying groups of related texts published within a relatively short period.
2. **Long-term textual recurrence**: Identifying relationships between similar texts published in different historical periods without treating them as a single continuous circulation event.
3. **Textual correspondence**: Identifying precisely which parts of newspaper articles were reused, including passages affected by transcription errors.

Together, these methods aim to produce more coherent and historically interpretable text reuse data. They support research into both the immediate circulation of news and the longer-term reuse of textual material across generations.

---

## 1. Problem Statement & Historical Context

When applying pairwise text reuse detection software such as [`passim`](https://github.com/dasmiq/passim) to historical corpora (spanning 200+ years of newspaper archives with noisy OCR), two major structural failure modes arise:

### 1.1 Monster Drift Clusters (Transitive Chaining)
Passim builds text reuse clusters as connected components of pairwise passage matches. In historical newspapers, recurring legal, financial, or administrative formulas (e.g., *"Convocation à l'Assemblée générale"*, *"Ordre du jour"*, *"Bilan et comptes"*) act as permanent lexical bridges connecting unrelated news stories across decades.

- **Observed Impact**: Giant "monster clusters" emerge (such as cluster `c307` containing **42,220 passages spanning 141 years from 1873 to 2014**). While individual pairwise links have high surface similarity, the cluster as a whole has 0% shared narrative coherence and conflates hundreds of completely independent historical events.

> [!NOTE]
> **In plain language — Why very large clusters can be misleading**
>
> When the same text appears in several newspapers, we want to identify these publications as instances of text reuse. However, newspapers also repeatedly published standard expressions, such as announcements of public meetings or financial reports.
>
> These recurring expressions can accidentally connect thousands of otherwise unrelated articles. As a result, the system may group together texts published decades apart that have little historical connection.
>
> Our refinement method aims to separate these artificially large groups into smaller collections of articles that genuinely belong together.

### 1.2 Brittle Passage Boundary Alignment & OCR Corruption
Passim pairs often include surrounding boilerplate or adjacent paragraphs because initial windowing is coarse. Furthermore, historical OCR introduces character substitutions, dropouts, dialectal spelling, and hyphenations (`Lansanne s` $\leftrightarrow$ `Lausanne`, `Monireux` $\leftrightarrow$ `Montreux`, `toajours` $\leftrightarrow$ `toujours`). Standard exact $k$-mer matching either breaks completely at the first OCR typo or produces twisted cross-over matches when text blocks are transposed.

> [!NOTE]
> **In plain language — Finding the text that was actually reused**
>
> Historical newspapers were digitized using optical character recognition (OCR), which converts scanned pages into searchable text. This process frequently introduces errors, especially in older newspapers.
>
> For example, the place name *Montreux* might be recognized as *Monireux*. Two newspapers may therefore contain essentially the same text even though their digitized versions differ.
>
> Our method identifies the portions of text that correspond across publications, tolerates common transcription errors, and excludes surrounding material that was not part of the reuse.

### 1.3 Upstream `lexicaloverlap` Metric Flaw
The original metric computed the mutual $N$-way set intersection of all vocabulary sets in a cluster:
$$\bigcap_{i=1}^N V_i$$
For any cluster of size $N > 3$, this intersection almost always drops to $0.0\%$, making it useless for distinguishing tight wire stories from drifting monster clusters.

---

## 2. Existing Data: Structure and Storage Layout

All refinement inputs are the published outputs of the passim run `textreuse_passim_v1-0-0`, stored in the Switch Cloud S3 bucket `41-processed-data-staging` (endpoint `https://os.zhdk.cloud.switch.ch/`). They are also the inputs of the Solr indexer (`impresso-pyindexing`, `impresso_solr/solr_importers/textreuse.py`), so any refined output must stay compatible with them.

```
s3://41-processed-data-staging/textreuse/textreuse_passim_v1-0-0/
├── components/                  intermediate passim components
└── results/
    ├── tr_clusters/             87 files  tr_clusters-NNNN.jsonl.bz2            (0.41 GB)
    ├── tr_passages/             4,297 files  <NP>/tr_passages-<NP>-<YYYY>.jsonl.bz2  (9.31 GB)
    └── tr_doc_cluster_index/    content item -> cluster ids
```

### 2.1 Identifiers

| Identifier | Format | Example |
| :--- | :--- | :--- |
| Content item (`ci_id`) | `<NP>-<YYYY>-<MM>-<DD>-<edition>-i<NNNN>` | `IMP-2008-01-12-a-i0056` |
| Cluster (`cluster_id`) | `tr-all-v1-24-c<n>` | `tr-all-v1-24-c467076` |
| Passage reference (in cluster records) | `<ci_id>@<begin>:<end>` | `IMP-2008-01-12-a-i0056@744:1245` |
| Passage id (in passage records) | `c<n>-<ci_id>@<begin>:<end>` | `c467076-IMP-2008-01-12-a-i0056@744:1245` |

Newspaper codes (`<NP>`) contain no hyphen, so `ci_id.split("-")` yields exactly six parts (the indexer relies on this).

### 2.2 Cluster records (`tr_clusters`)

One JSON line per cluster. **Passages are referenced by id only — no dates or texts.**

```json
{"id": "tr-all-v1-24-c467076", "min_date": "2001-10-05", "max_date": "2013-02-02",
 "cluster_size": 33, "time_delta": 4138, "newspapers": ["EXP", "IMP"],
 "passages": ["IMP-2008-01-12-a-i0056@744:1245", "..."],
 "doc_ids": ["EXP-2003-09-27-a-i0132", "..."], "lexical_overlap": 23.86}
```

The cluster files are not ordered or indexed by cluster id: finding one cluster means scanning the files.

### 2.3 Passage records (`tr_passages`)

One JSON line per passage, grouped per newspaper and year (written by `passages_by_title_year.py`). Each record already carries its cluster's id and statistics:

```json
{"id": "c120259196311-actionfem-1927-11-15-a-i0002@2636:3068",
 "ci_id": "actionfem-1927-11-15-a-i0002", "cluster_id": "tr-all-v1-24-c120259196311",
 "date": "1927-11-15", "begin": 2636, "end": 3068,
 "pages": [{"id": "actionfem-1927-11-15-a-p0008", "seq": 8, "regions": [{"start": 2636, "length": 432, "coords": {"x": 1009, "y": 2169, "w": 850, "h": 480}}]}],
 "text": "Française qui\népouse un étranger reste Française ...", "title": "La nouvelle loi de la nationalité française.",
 "cluster_size": 2, "cluster_time_delta": 97, "cluster_lexial_overlap": 51.92,
 "connected_clusters": ["tr-all-v1-24-c8590382170", "..."], "n_connected_clusters": 3}
```

Note the upstream misspelling `cluster_lexial_overlap`. A content item can contain passages of several clusters (`connected_clusters`).

### 2.4 Document–cluster index (`tr_doc_cluster_index`)

One line per content item, used to add `cluster_id_ss` to the main Solr index:
`{"docid": "actionfem-1927-12-15-a-i0014", "clusters": "['tr-all-v1-24-c487298']", "title_year": "actionfem-1927"}` (note: `clusters` is a stringified Python list).

### 2.5 Consequence for refinement: the cluster-passage view

Refinement works per cluster and needs every passage with its date and text, but the data is split the other way round: cluster records hold only ids, and texts are filed by newspaper-year. Joining them on the fly per cluster is impractical (a cluster's passages can be spread over hundreds of files). Therefore `scripts/compile_cluster_passages.py` regroups `tr_passages` **once** into a cluster-centric view (no join with `tr_clusters` is needed, since passage records already carry `cluster_id`, `cluster_size` and `cluster_time_delta`):

```
<output>/passages/bucket=<k>/part.*.parquet   one row per passage, k = crc32(cluster_id) % n_buckets,
                                              sorted by (cluster_id, date, id); page coordinates dropped
<output>/clusters/part.*.parquet              one row per cluster: cluster_size, n_passages_found,
                                              cluster_time_delta, min/max_date, n_newspapers, bucket
```

- One cluster is read with `read_cluster_passages(root, cluster_id, n_buckets)`; the bucket is computed from the id, so no lookup index is needed.
- `n_passages_found != cluster_size` flags incomplete clusters (expected only for partial runs).
- `cluster_lexial_overlap` is renamed `cluster_lexical_overlap`.

Validation (Nov 2026): a run restricted to the newspapers `EXP,IMP` (338 input files, 16 buckets) took ~5 min with 4 local workers and produced 3.84M clusters / 3.83 GB, written to `s3://130-component-sandbox/textreuse/textreuse_passim_v1-0-0/tr_clusters_with_passages/`. Cluster `tr-all-v1-24-c467076` reads back complete (33/33 passages). The full corpus run (4,297 files, recommended 256 buckets) has not been done yet. Operational details: [`HOWTO.md`](HOWTO.md).

---

## 3. Architecture Overview

The refinement system consists of two synergistic layers:

```mermaid
flowchart TD
    subgraph Layer1 [1. Temporal Episode Decomposition & Cross-Episode Linkage]
        M[Passim Monster Cluster] --> T[Temporal Gap Bisection]
        T -->|Gap > max_gap_days e.g. 60d| E[Independent Historical Episodes]
        E --> L[Louvain Community Detection]
        L --> S[Coherent Synchronic Episodes]
        S --> P[Multi-Prototype Signature Selection]
        P -->|Length-Stratified Prototypes| X[Cross-Episode Candidate Filter]
        X -->|Verified contiguous alignment| G[Cross-Episode Evidence Graph]
    end

    subgraph Layer2 [2. Two-Phase Passage Alignment]
        Pair[Pair of Passages] --> Ph1[Phase 1: Collinear Exact Anchors]
        Ph1 -->|k-mer >= 3 tokens with Monotonic DP| Gap[Unaligned Token Gaps]
        Gap --> Ph2[Phase 2: Local Bipartite OCR Recovery]
        Ph2 -->|difflib ratio >= 0.65, incl. leading/trailing gaps| A[Refined High-Fidelity Alignment]
    end

    Layer1 --> Layer2
```

> [!NOTE]
> **In plain language — How the refinement process works**
>
> The refinement process improves text reuse detection in two complementary ways.
>
> First, it examines groups of potentially related newspaper passages and separates those that belong to different historical events or textual traditions.
>
> Second, it compares the passages within these groups more precisely to determine which words and sentences were actually reused, even when the digitized text contains errors.
>
> The result is a more reliable representation of how newspaper content circulated, was reproduced, and changed over time.

> [!NOTE]
> **Finalized Alignment, Trimming & Determinism Rules (Dec 2026)**
> - **Offset-preserving de-hyphenation**: `tokenize_with_offsets` matches `\w+(?:[-¬]+\s+\w+)*` and strips `[-¬]+\s+` from the normalized token while keeping the exact `[start, end)` character span in the raw text (same normalization in `_candidate_pairs_by_kmer`).
> - **Smith-Waterman edge scoring**: Phase 2 leading/trailing gap recovery walks outward from the first/last anchor with a cumulative score (`+2` content word `len >= 4`, `+1` short word, `-2` unmatched) so isolated function words across long unrelated stretches cannot pull `lcs_begin`/`lcs_end` outward.
> - **Boundary punctuation snapping**: `expand_boundary_punctuation` snaps `lcs_begin`/`lcs_end` over immediately attached leading/trailing punctuation (`«`, `"`, `.`, `!`, `?`, `»`, etc.).
> - **Cross-episode link spans & linked-singleton trimming**: `link_cross_episodes` records `related_cluster_spans` (`{"begin", "end", "text"}`) alongside `related_cluster_overlaps`, and trims 1-passage linked episodes against their strongest linked partner's medoid (`min_anchor_tokens=6`).
> - **Large episodes (`> 500` passages)**: unmatched passages are recursively reclustered on their own evidence rather than merged into a catch-all group.
> - **Two-phase anchor chaining**: exact runs are flushed at both matrix boundaries (last column and last row), and collinear chaining enforces disjointness in **both** passages (`end_a <= start_a` and `end_b <= start_b`).
> - **Hash-seed-independent Louvain & medoid selection**: component subgraphs are built with sorted nodes and edges before calling `louvain_communities`, and medoid candidates are sorted by stable passage ID, ensuring identical outputs across `PYTHONHASHSEED` values.

---

## 4. Temporal Episode Decomposition & Cross-Episode Linkage (`scripts/post_hoc_clustering.py`)

To break giant transitive drift components into tight, historically meaningful units without severing genuine diachronic connections (such as 50- or 100-year commemorative reprints), the refinement pipeline implements a two-stage procedure: **Temporal Episode Decomposition** followed by **Cross-Episode Textual Linkage**.

### 4.1 Methodological Distinctions: Episodes, Relations, and Transmission

When clustering text reuse across centuries, the system explicitly separates clustering mechanics from historical interpretation:

| Entity | Analytical Meaning | Computational Definition | Primary Purpose |
| :--- | :--- | :--- | :--- |
| **Episode** | Temporally and lexically coherent reuse cluster | Synchronic group bounded by `time_delta <= max_gap_days` and dense internal LCS connectivity | Study synchronic news diffusion and contemporary circulation |
| **Episode Relation** | Evidence-supported textual similarity between two episodes | Verified contiguous text alignment between episode prototypes (`>= K_tokens` or Phase 2 alignment score) | Study diachronic reuse, reception, and candidate recurrence |
| **Historical Transmission** | Directional lineage from source to descendant | **Not inferred automatically by algorithm**; requires domain/provenance metadata | Preserve candidate links for digital historians to evaluate |

> [!NOTE]
> **In plain language — A text can have more than one historical life**
>
> Imagine that a political declaration was published in several newspapers in 1820. One hundred years later, newspapers reproduced parts of the same declaration to commemorate its anniversary.
>
> These publications are related because they contain the same historical text. However, they represent two different moments of circulation.
>
> Our approach preserves this distinction. It groups publications from 1820 into one episode and those from 1920 into another, while recording the textual relationship between them.
>
> Historians can therefore investigate both how information circulated at a particular moment and how older texts were rediscovered, reproduced, or reinterpreted by later generations.

> [!IMPORTANT]
> **Lineage Membership vs. Demonstrated Transmission (Similar texts do not prove direct copying)**:
>
> When two newspapers publish similar texts, we can establish that their wording is related. However, this does not tell us exactly how the text traveled between them.
>
> A later newspaper might have copied an earlier newspaper, but it might also have used a book, an official publication, an archive, or another source that is not represented in the collection.
>
> The system therefore identifies textual relationships without automatically claiming direct transmission between publications. Establishing the historical circumstances of transmission remains a task for researchers, potentially supported by additional documentary evidence.

---

### 4.2 Step 1: Temporal Gap Bisection
News events and text reuse stories are naturally bursty. When a cluster spans decades, any time gap exceeding a threshold (default: `max_gap_days = 60`) represents an insurmountable temporal boundary for contemporary circulation:

1. Passages within a monster component are sorted chronologically by publication date.
2. If `delta_t = t_{i+1} - t_i > max_gap_days`, the cluster is sliced into independent temporal episodes.
3. **Result**: In the curated 18-passage excerpt of cluster `c307` (`sample_data/`), bisection yields 5 episodes: four short bursts in 1873–1874 and an isolated 1973 centenary reprint. (A figure of 29 episodes for the full 42k-passage cluster was reported earlier; it has not been re-verified on the current data.)

> [!NOTE]
> **In plain language — Separating different moments of circulation**
>
> Newspaper stories often circulate intensively over a relatively short period. A report might appear in several newspapers over a few days or weeks and then disappear.
>
> If similar text reappears decades later, it may represent a different historical phenomenon, such as a retrospective article or commemorative reprint.
>
> The system therefore separates periods of circulation when sufficiently long gaps occur between publications. This allows researchers to study individual episodes of news circulation without confusing them with much later appearances of similar texts.
>
> *Methodological qualification:* The 60-day threshold is an operational parameter tuned for historical press dynamics, not a universal historical law. It can be adjusted depending on publication frequency and corpus characteristics.

---

### 4.3 Step 2: Louvain Community Detection (Within-Episode)
Within each temporal episode, `partition_by_lcs_communities` builds a **shared-word-run graph**:
- Nodes: passages in the episode.
- Edges: two passages are linked if they share a contiguous run of at least `min_tokens` words (default 6); the edge weight is the length of the longest such run (`longest_contiguous_matching_span`).
- Disconnected passages become singletons; each connected component is then partitioned with **Louvain** modularity optimization (`networkx.algorithms.community.louvain_communities`, `resolution=1.0`, `seed=42`).

`recluster_monster_component` applies this only to episodes with more than 2 passages.

> [!WARNING]
> Earlier versions of this document described a token-Jaccard graph pruned at `similarity_threshold = 0.15`. That is not what the code does: the `--similarity-threshold` option of the Dask script is only used as `min_tokens` when it is `>= 1`; otherwise `min_tokens = 6` applies.

> [!NOTE]
> **In plain language — Distinguishing different stories published at the same time**
>
> Articles published around the same date do not necessarily concern the same event.
>
> For example, newspapers might publish reports about a railway accident, parliamentary proceedings, and financial announcements during the same week.
>
> The system checks which texts share longer word-for-word passages and identifies groups whose members are tightly connected in this way. This helps distinguish separate stories even when they circulated during the same period. However, shared vocabulary alone does not guarantee that the articles concern the same historical event.

---

### 4.4 Step 3: Cross-Episode Textual Linkage

While temporal bisection successfully halts transitive drift across decades, a pure chronological cut would permanently sever long-range historical reprinting (e.g. an 1820 proclamation reprinted verbatim in 1920). 

To restore these connections without re-creating monster drift, cross-episode linkage runs across the decomposed episodes:

> [!IMPORTANT]
> **Implementation status:** the design below is not yet implemented in `scripts/`. The notebook `notebooks/explore_cluster_refinement.ipynb` contains a minimal version (`link_episodes`): the longest passage of the first and last episode are compared with `longest_contiguous_matching_span` (`min_tokens = 5`). Multi-prototype signatures, candidate filtering and the episode relation graph are planned.

#### 1. Multi-Prototype Episode Signatures (Avoiding Single-Medoid Blind Spots)
A single episode medoid can miss genuine historical relationships when an episode contains multiple textual variants (e.g. an 1820 episode containing 10 short telegram summaries and 1 complete declaration; a simple medoid would select the short summary, missing a 1920 reprint of the full declaration).
The system selects a prototype budget $K \in [2, 4]$ per episode:
- **Longest Variant**: Captures the maximal unabbreviated text form.
- **Centroid / Medoid**: Captures the consensus/dominant form.
- **Residual Modality**: Captures high-variance sub-branches if the episode has multiple internal communities.

> [!NOTE]
> **In plain language — Comparing groups without reading every article**
>
> A group of related newspaper articles may contain several versions of the same text. Some reproduce the complete original, while others publish shortened or modified versions.
>
> Instead of comparing every article with every article in another group, the system selects a small number of representative passages. These capture different versions of the text, including longer and shorter forms.
>
> This makes it possible to identify similarities between groups more efficiently while reducing the risk of overlooking relationships that involve less common textual variants.

#### 2. Two-Stage Candidate Filtering and Alignment Verification
- **Candidate Generation**: Lightweight token-vocabulary overlap (MinHash / token Jaccard $\ge 0.20$) evaluates prototype pairs across episodes.
- **Link Verification**: Candidates are validated using strict contiguous token alignment (`longest_contiguous_matching_span` with $\ge 25$ words) or Phase 2 OCR-tolerant alignment. Bag-of-words formula false-positives are discarded.

> [!NOTE]
> **In plain language — Checking whether two episodes really share text**
>
> Two groups of newspaper articles may contain similar vocabulary without reproducing the same text. For example, reports about parliamentary elections may repeatedly use the same political terminology.
>
> The system therefore checks potential relationships in two steps. First, it identifies groups that share enough vocabulary to justify further comparison. Second, it examines whether their passages contain substantial sequences of corresponding words.
>
> This additional verification helps distinguish actual textual reuse from superficial similarities caused by recurring expressions or common subject matter.

#### 3. Graph Adjacency vs. Transitive Family Drift
Cross-episode relations are stored as an **attributed adjacency graph** ($G = (V_{\text{episodes}}, E_{\text{relations}})$), **not** merged into flat connected components. Merging episodes via blind graph transitivity would reproduce the exact same monster drift at the episode level ($A \sim B \sim C$). Sub-clusters remain independent analytical entities carrying explicit `cross_episode_relations` metadata pointers.

> [!NOTE]
> **In plain language — Keeping related episodes separate**
>
> Suppose a newspaper text from 1820 resembles one published in 1850, and the 1850 version resembles another published in 1920. This does not necessarily mean that the texts from 1820 and 1920 are themselves closely similar.
>
> Rather than combining all three episodes into one large group, the system records the relationships between them individually.
>
> This preserves evidence of long-term textual connections without assuming that every indirectly connected article belongs to the same historical story.

---

### 4.5 Computational Complexity Profile

The computational cost of post-hoc refinement is decomposed as follows:

| Stage | Operation | Complexity | Typical Runtime Profile |
| :--- | :--- | :--- | :--- |
| **Bisection** | Chronological sort & gap scan | $O(N \log N) + O(N)$ | $< 0.01\text{s}$ for 40k passages |
| **Within-Episode Community** | Pairwise LCS / Louvain on episode $n$ | $\sum O(n_k^2 \cdot L)$ | **Dominant step:** seconds for $n_k \le 500$; requires LSH pre-filtering if $n_k > 2000$ |
| **Candidate Filtering** | Set intersection of $K$ prototypes across $M$ episodes | $O(M^2 \cdot K^2)$ | $< 0.01\text{s}$ ($M=30, K=3 \implies 405$ prototype pairs) |
| **Link Verification** | Contiguous DP alignment on candidate pairs | $O(C \cdot L)$ | $< 0.05\text{s}$ (evaluates only the $<5\%$ passing candidates) |

Splitting $N = 40,000$ into $M = 29$ episodes of $n_k \approx 500$ reduces the pairwise comparison space from $\frac{N(N-1)}{2} \approx 800\text{M}$ to $\sum \frac{n_k^2}{2} \approx 3.6\text{M}$ pairs—a **$220\times$ speedup**—while cross-episode linkage adds negligible overhead.

---

### 4.6 Sample Pairwise Jaccard Cohesion (`lexicaloverlap`)
The upstream metric in `scripts/postprocess_textreuse_clusters.py` was replaced with deterministic pairwise Jaccard sampling:
$$\text{Cohesion}(C) = \frac{1}{|S|} \sum_{(i, j) \in S} \frac{|V_i \cap V_j|}{|V_i \cup V_j|} \times 100\%$$
where $S$ is sampled up to $M = 50$ pairs deterministically using `random.Random(42)`. This provides a stable $[0\%, 100\%]$ measure of internal lexical cohesion that scales efficiently to clusters of any size.

> [!NOTE]
> **In plain language — Measuring how closely the texts resemble one another**
>
> Once articles have been grouped together, researchers need a way to assess how similar their wording actually is.
>
> The system calculates a score based on the vocabulary shared between pairs of passages. Higher scores indicate greater lexical similarity within the group.
>
> This measure helps identify groups containing closely related texts and those that may still combine different material.
>
> *Cautionary note:* Lexical similarity measures resemblance in wording, not necessarily similarity in meaning or historical context.

---

## 5. Two-Phase Passage Alignment (`scripts/alignment_refinement.py`)

Once passages are grouped into coherent clusters, their boundaries and shared textual spans are aligned down to the character level using a two-phase anchor-and-fill algorithm.

> [!NOTE]
> **In plain language — Identifying reused passages despite transcription errors**
>
> Consider two newspapers that published nearly identical reports. One version contains additional sentences, while the other has several OCR errors.
>
> The system first identifies sequences of words that match exactly and appear in the same order. It then examines the intervening passages to find words that are probably equivalent despite minor spelling or recognition differences.
>
> This produces a more precise identification of the reused text and makes it possible to highlight corresponding passages in different newspaper articles.

### 5.1 Phase 1: Collinear Exact Anchors
Exact word matching is fast and unambiguous, but text reuses often contain insertions, omissions, or transposed blocks (e.g., an agency list moved from bottom to top).

1. **Tokenization with Character Offsets**: Tokens are extracted preserving their exact character start/end coordinates in the raw text:
   `[(start_0, end_0, token_0), ...]`.
2. **$k$-mer Anchoring**: Exact contiguous matches of length $\ge k$ (default: `k = 3` tokens) are identified between passage $A$ and passage $B$.
3. **Monotonic Dynamic Programming Chaining**: To prevent crossing / twisted alignment bounds caused by transposition, candidate anchors are chained by finding the Longest Common Increasing Subsequence of token indices:
   $$\text{Anchor}_1(i_1, j_1) \prec \text{Anchor}_2(i_2, j_2) \iff i_1 + L_1 \le i_2 \text{ and } j_1 + L_1 \le j_2$$
   This guarantees strictly monotonic narrative flow across both documents.

### 5.2 Phase 2: Local Bipartite OCR Gap Resolution
Phase 2 examines the unaligned token gaps
- between each pair of consecutive anchors $(\text{Anchor}_k, \text{Anchor}_{k+1})$, and
- before the first anchor and after the last anchor (the `max_gap_tokens` tokens adjacent to it),

provided both sides of the gap are non-empty and at most `max_gap_tokens` (default 15) long. Because each gap is bounded by anchors, fuzzy matching is local and cannot drift:
1. **Similarity**: for tokens $u \in \text{Gap}_A$, $v \in \text{Gap}_B$, `difflib.SequenceMatcher` ratio $\text{sim}(u, v) = \frac{2M}{|u| + |v|}$.
2. **Greedy assignment**: tokens of $A$ are processed left to right; each takes its most similar unused token of $B$ if $\text{sim} \ge$ `ocr_sim_threshold` (default 0.65). Word order inside a gap is not enforced.
3. **Spans**: matches are reported as character spans tagged `exact` (sim = 1) or `ocr`.

Edge gaps were added in Nov 2026: before that, typos after the last anchor (e.g. `Monireux` ↔ `Montreux`, `toajours` ↔ `toujours` in a short sentence) were silently missed.

### 5.3 Medoid Selection & Bounding Box Refinement
When refining passages within a multi-passage cluster against a reference medoid:
1. **Coverage / Containment Medoid Selection**: Rather than symmetric Jaccard (which unfairly favors shorter, heavily-edited excerpts), candidate medoids are scored by **token containment / coverage**:
   $$\text{score}(i) = \frac{1}{N-1} \sum_{j \neq i} \frac{|T_i \cap T_j|}{|T_j|}$$
   This selects the most complete witness of the text (e.g. an article printing ranks 1–20 rather than an excerpt printing only ranks 1–15), preventing valid reuse in longer passages from being truncated as false "tail noise".
2. **Two-Phase Span Projection**: Passages are aligned to the coverage medoid using `align_two_phase_with_ocr`. The refined span spans from the first aligned token (exact anchor or OCR recovery) to the last.
3. **Punctuation & Whitespace Absorption**: Trivial boundary margins ($\le 3$ characters with no alphanumeric tokens, e.g. `.` or `.\n`) are absorbed into the passage text rather than struck out as trimmed text. Only substantive extraneous material ($> 3$ chars or containing alphanumeric words) is trimmed.

---

## 6. Production Benchmark Results

The alignment algorithm was benchmarked on production 19th-century Swiss newspaper text reuse from the Impresso corpus (`JDG`, `GAV`, `NV2`):

| Test Case | Archetype | Phase 1 Exact Anchors | Phase 2 OCR Recoveries | Example Recovered OCR Pairs |
|---|---|:---:|:---:|---|
| **Diplomatic Press Dispatch**<br>(JDG vs GAV, 1856-06-13) | Wire dispatch with line breaks & typos | 10 anchors | 12 words | `toajours` $\leftrightarrow$ `toujours` (88%)<br>`lieui` $\leftrightarrow$ `lieux` (80%)<br>`placi` $\leftrightarrow$ `place` (80%)<br>`em-pereur` $\leftrightarrow$ `empereur` (86%) |
| **Pleigne Poisoning Bulletin**<br>(JDG vs GAV, 1856-10-25) | Regional news story | 7 anchors | 5 words | `conslernaiion` $\leftrightarrow$ `consternation` (85%)<br>`entants` $\leftrightarrow$ `enfants` (86%)<br>`délémont` $\leftrightarrow$ `delémont` (88%) |
| **Marché de Sion**<br>(GAV 1856-08-07 vs 1856-12-04) | Tabular commodity prices | 3 anchors | 5 words | `fichelin` $\leftrightarrow$ `ûchelin` (80%)<br>`OrgV` $\leftrightarrow$ `Orge` (75%)<br>`Mais` $\leftrightarrow$ `Maïs` (75%) |
| **Vaud Loan Subscription**<br>(NV2 1873-09-13 vs 1873-09-16) | Complex list & OCR corruption | 10 anchors | 14 words | `Monireux` $\leftrightarrow$ `Montreux` (88%)<br>`Lansanne s` $\leftrightarrow$ `Lausanne` (88%)<br>`vandolse` $\leftrightarrow$ `vaudolse` (88%) |

Interactive visual comparisons can be viewed by opening [`two_phase_ocr_alignment_visualization.html`](two_phase_ocr_alignment_visualization.html) in any browser.

---

## 7. API Reference & Code Usage

### 7.1 Distributed Dask Orchestration Pipeline (`scripts/dask_orchestration_refinement.py`)
To process the entire corpus stored across S3 bz2 partitions in parallel:

```bash
python scripts/dask_orchestration_refinement.py \
    --log-file=logs/refinement_run.log \
    --s3-bucket=41-processed-data-staging \
    --s3-cluster-input=textreuse/textreuse_passim_v1-0-0/results/tr_clusters/ \
    --s3-output-dir=textreuse/textreuse_passim_v1-0-0/results/refined/ \
    --max-gap-days=60 \
    --n-workers=16
```

> [!WARNING]
> **Not functional on the current data.** The script reads `tr_clusters`, whose `passages` are id strings without dates or texts (section 2.2). Monster clusters therefore fail in the temporal split (`'str' object has no attribute 'get'`, caught and written out with `processing_error`), and all other clusters pass through unrefined. Its unit test uses embedded passage dicts and hides this. It must be switched to the cluster-passage view (section 2.5). Further known issues: sub-clusters inherit the parent's `doc_ids`, `newspapers`, dates, `time_delta` and `lexical_overlap` (only `cluster_size` is recomputed) and embed passage dicts, so they would not match the indexer's cluster schema; `--batch-size` is unused; the `time_delta > 365` rule flags many small clusters as monsters; there is no size cap for very large episodes.

Intended pipeline flow:
1. Streams bz2 JSON Lines partitions into distributed Dask Bags.
2. Identifies monster clusters (`size > 100` or `time_delta > 365d`).
3. Breaks monster drift components into episodic sub-clusters using temporal bisection and Louvain community detection.
4. Refines passage boundaries via medoid LCS alignment.
5. Re-partitions and persists refined cluster and passage records back to S3.

### 7.2 Two-Phase Passage Alignment
```python
from scripts.alignment_refinement import align_two_phase_with_ocr

text_a = "A Lausanne: Banque cantonale vandolse ... A Monireux:"
text_b = "A Lausanne: Banque cantonale vaudolse ... A Montreux:"

result = align_two_phase_with_ocr(
    text_a, 
    text_b, 
    min_anchor_tokens=3,
    ocr_sim_threshold=0.65,
)

print(f"Anchors found: {result['anchor_count']}")
print(f"OCR typo pairs recovered: {len(result['ocr_matches'])}")
for ta, tb, sim in result['ocr_matches']:
    print(f"  Recovered: {ta} <-> {tb} ({sim*100:.1f}%)")

# Exact character spans for highlighting
# result['spans_a'] -> list of (start_char, end_char, 'exact' | 'ocr')
```

### 7.3 Cluster Medoid Refinement
When refining passages across an entire cluster:
```python
from scripts.alignment_refinement import refine_cluster_passages_with_medoid

passages = [
    {"id": "p1", "text": "..."},
    {"id": "p2", "text": "..."},
    {"id": "p3", "text": "..."}
]

refined_passages = refine_cluster_passages_with_medoid(passages)
# Each passage now contains 'lcs_token_count', 'lcs_begin', 'lcs_end' and 'lcs_text'
```

### 7.4 Re-Clustering Monster Components
```python
from scripts.post_hoc_clustering import recluster_monster_component

# passages: list of dicts with at least "id", "date" (YYYY-MM-DD) and "text",
# e.g. from read_cluster_passages(...).to_dict("records")
subclusters = recluster_monster_component(passages, max_gap_days=60, min_tokens=6)
print(f"Split into {len(subclusters)} sub-clusters.")
```

---

## 8. Testing

The automated test suite is in `tests/`:

```bash
PYTHONPATH=. pytest tests/                                     # 25 tests
PYTHONPATH=. pytest tests/ --ignore=tests/test_s3_integration.py   # offline only
```

`tests/conftest.py` mocks `dask`, `impresso_commons`, `impresso_essentials` and `docopt`, so unit tests do not need them; `test_lexicaloverlap.py` needs `pandas`.

- [`tests/test_lexicaloverlap.py`](tests/test_lexicaloverlap.py): pairwise Jaccard metric, empty clusters, sampling stability.
- [`tests/test_alignment_refinement.py`](tests/test_alignment_refinement.py): tokenization offsets, contiguous span extraction, medoid selection.
- [`tests/test_post_hoc_clustering.py`](tests/test_post_hoc_clustering.py): temporal bisection, date parsing, Louvain splitting.
- [`tests/test_two_phase_alignment.py`](tests/test_two_phase_alignment.py): collinear anchor chaining, OCR recovery between anchors and in leading/trailing gaps.
- [`tests/test_dask_orchestration.py`](tests/test_dask_orchestration.py): per-cluster processing (currently with embedded passages, not the real record shape).
- [`tests/test_compile_cluster_passages.py`](tests/test_compile_cluster_passages.py): bucketing, passage projection on the real `tr_passages` schema, selection thresholds.
- [`tests/test_s3_integration.py`](tests/test_s3_integration.py): live S3 checks (skipped without `.env` credentials).

---

## 9. Full-Corpus Sandbox Run Results (2026-11-14)

Executed on `s3://130-component-sandbox/textreuse/textreuse_passim_v1-0-0/` across 256 hash buckets (`9.30 GB` compressed output in `results/refined/refined_clusters_b*.jsonl.bz2`):

| Metric | Count |
| :--- | ---: |
| **Total clusters (output)** | 10,402,152 |
| **Unsplit clusters** | 7,690,022 |
| **Split parent clusters** | 930,924 |
| **Sub-clusters (from split parents)** | 2,712,130 |
| **Singletons (`size == 1`)** | 2,110,886 (2,110,663 from sub-clusters) |
| **Multi-passage clusters (`size >= 2`)** | 8,291,266 |
| **Total passages** | 23,480,319 |
| **Mean cluster size / time delta** | 2.26 passages / 10.44 days |

- Monster sub-clusters are trimmed against their medoid via `refine_cluster_passages_with_medoid`, populating `lcs_token_count`, `lcs_begin`, `lcs_end`, and `lcs_text` on each passage.
