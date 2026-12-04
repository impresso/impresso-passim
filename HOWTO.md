# Impresso Text-Reuse Cluster Refinement — Operations Guide

Runbook for building the cluster-passage view and running the post-hoc cluster refinement. For the method and the data model see [`CLUSTER_REFINEMENT_README.md`](CLUSTER_REFINEMENT_README.md) (section 2 describes the existing data in detail).

> [!IMPORTANT]
> **Status (Dec 2026)**
> - **Unified single-stage pipeline (`scripts/postprocess_passim.py`) — completed full-corpus sandbox run (`unified_v1`)**: reads raw passim `out.json/` (`4,323` files), preserves `pages`/bounding-box coordinates, runs the **45-day Strict Episodic Model** + two-phase OCR-tolerant medoid trimming, and emits `impresso-pyindexing`-compatible `tr_clusters/` (9.66M clusters), `tr_passages/` (21.74M passages, enriched with `connected_clusters`), and `tr_doc_cluster_index/` (10.43M docs) in **~1h 53m** on 30 CPUs (`s3://130-component-sandbox/textreuse/textreuse_passim_v1-0-0/unified_v1/`).
> - Legacy two-stage flow (`compile_cluster_passages.py` + `dask_orchestration_refinement.py`) is retained for reference (`results/refined_v3_45d/`). See [`REFINEMENT_SUMMARY.md`](REFINEMENT_SUMMARY.md) for full-corpus results.

---

## 1. Data Flow (Unified Pipeline)

```
s3://41-processed-data-staging/textreuse/textreuse_passim_v1-0-0/components/passim_output/out.json/
        │  (4,323 raw passim part-*.json files with pages/coords)
        ▼
  Stage 1: scripts/postprocess_passim.py --stage=bucket   (~3 min, 24 workers)
        │  → <output>/_buckets/passages/bucket=<0..255>/*.parquet
        ▼
  Stage 2: scripts/postprocess_passim.py --stage=refine   (~1h 41m, 28-way parallel)
        │  → <output>/tr_clusters/tr_clusters_b<0..255>.jsonl.bz2
        │  → <output>/tr_passages/tr_passages_b<0..255>.jsonl.bz2
        ▼
  Stage 3: scripts/postprocess_passim.py --stage=index    (~9.5 min, 24 workers)
           → <output>/tr_doc_cluster_index/tr_doc_cluster_index-0000.jsonl.bz2
           → stream-enriches tr_passages_b*.jsonl.bz2 with connected_clusters
```

### Running the Unified Pipeline (30-CPU Server)

```bash
set -a && source .env && set +a
export AWS_REQUEST_CHECKSUM_CALCULATION=when_required
export AWS_RESPONSE_CHECKSUM_VALIDATION=when_required
export PYTHONPATH=.

INPUT="s3://41-processed-data-staging/textreuse/textreuse_passim_v1-0-0/components/passim_output/out.json"
OUTPUT="s3://130-component-sandbox/textreuse/textreuse_passim_v1-0-0/unified_v1"

# Stage 1: bucket raw passim out.json (~3 min)
.venv/bin/python scripts/postprocess_passim.py \
  --stage=bucket --input-path="$INPUT" --output-path="$OUTPUT" \
  --n-buckets=256 --n-workers=24 --log-file=logs/unified_v1_stage1.log

# Stage 2: refine 256 buckets in parallel (~1h 41m)
seq 0 255 | xargs -n 1 -P 28 -I {} bash -c '
  .venv/bin/python scripts/postprocess_passim.py \
    --stage=refine --output-path="$OUTPUT" --bucket="$1" \
    --max-gap-days=45 --min-tokens=6 --log-file="logs/unified_v1_b$1.log"
' _ {}

# Stage 3: build tr_doc_cluster_index & enrich tr_passages (~9.5 min)
.venv/bin/python scripts/postprocess_passim.py \
  --stage=index --output-path="$OUTPUT" --n-workers=24 --log-file=logs/unified_v1_stage3.log
```

### Legacy Two-Stage Data Flow (Reference)

```
s3://41-processed-data-staging/textreuse/textreuse_passim_v1-0-0/results/      (read-only inputs)
├── tr_clusters/            87 × tr_clusters-NNNN.jsonl.bz2             0.41 GB   cluster records, passage ids only
├── tr_passages/            4,297 × <NP>/tr_passages-<NP>-<YYYY>.jsonl.bz2  9.31 GB   passages with date, text, cluster_id
└── tr_doc_cluster_index/   content item -> cluster ids
        │                                   │
        │                                   ▼
        │                 scripts/compile_cluster_passages.py
        │                 regroup tr_passages by cluster (Dask, Parquet)
        │                                   │
        │                                   ▼
        │        <view>/passages/bucket=<k>/*.parquet   one row per passage, k = crc32(cluster_id) % n_buckets
        │        <view>/clusters/*.parquet              one row per cluster (sizes, dates, completeness)
        │                                   │
        ▼                                   ▼
 Solr indexer (impresso-pyindexing)   refinement: notebook / dask_orchestration_refinement.py (to be adapted)
```

Locations of the view:

| Purpose | Location |
| :--- | :--- |
| Tests / validation | `s3://130-component-sandbox/textreuse/textreuse_passim_v1-0-0/tr_clusters_with_passages/` |
| Production (proposed, not yet written) | `s3://41-processed-data-staging/textreuse/textreuse_passim_v1-0-0/derived/tr_clusters_with_passages/` — keep it out of `results/`, which holds the indexer inputs |

The script's built-in default `--output-dir` is `…/results/tr_clusters_with_passages`; always pass `--output-bucket` / `--output-dir` explicitly.

---

## 2. Requirements

- Python ≥ 3.10 (tested with 3.11).
- Packages: `dask[distributed,dataframe]`, `pandas`, `pyarrow`, `s3fs`, `docopt`, `impresso-essentials`, `networkx` (Louvain via `networkx.algorithms.community`; `python-louvain` is not used), `pytest`.
- Compute (compilation): 8 workers and ~32 GB RAM on one node are a reasonable start; the shuffle spills to `DASK_TEMPORARY_DIRECTORY`, so provide ≥ 50 GB of fast local scratch.

---

## 3. Credentials and Environment

`impresso_essentials` loads S3 credentials from a `.env` file in the working directory:

```bash
SE_ACCESS_KEY=<access key>
SE_SECRET_KEY=<secret key>
SE_HOST_URL=https://os.zhdk.cloud.switch.ch/
```

Optional:

```bash
DASK_TEMPORARY_DIRECTORY=/scratch/dask
PYTHONPATH=.            # scripts import each other as scripts.<module>
```

`compile_cluster_passages.py` sets `AWS_REQUEST_CHECKSUM_CALCULATION=when_required` and `AWS_RESPONSE_CHECKSUM_VALIDATION=when_required` itself. Other scripts that **write** to S3 with botocore ≥ 1.36 need the same two variables (see section 6).

> [!CAUTION]
> Never commit `.env`. Tests and notebooks only read S3; writes go to the sandbox bucket unless a production run is explicitly planned.

---

## 4. Tests

```bash
PYTHONPATH=. pytest tests/ -q                                       # all tests (incl. S3 if .env set)
PYTHONPATH=. pytest tests/ -q --ignore=tests/test_s3_integration.py   # 37 offline tests
```

---

## 5. Building the Cluster-Passage View

### 5.1 Local smoke test (S3 read-only)

```bash
PYTHONPATH=. python scripts/compile_cluster_passages.py \
    --log-file=logs/compile_smoke.log \
    --max-files=20 --n-buckets=16 --n-workers=4 \
    --local-output=/tmp/cview
```

~10 s; 25k clusters, all flagged incomplete (expected: 20 files cover only a few titles).

### 5.2 Validation run into the sandbox

Restrict to the newspapers of a known cluster and check it is complete:

```bash
PYTHONPATH=. python scripts/compile_cluster_passages.py \
    --log-file=logs/compile_sandbox.log \
    --titles=EXP,IMP --n-buckets=16 --n-workers=4 \
    --output-bucket=130-component-sandbox \
    --output-dir=textreuse/textreuse_passim_v1-0-0/tr_clusters_with_passages
```

Reference result: 338 input files, ~5 min, 3,844,421 clusters, 3.83 GB. Check:

```python
from impresso_essentials.io.s3 import IMPRESSO_STORAGEOPT
from scripts.compile_cluster_passages import read_cluster_passages
root = "s3://130-component-sandbox/textreuse/textreuse_passim_v1-0-0/tr_clusters_with_passages"
df = read_cluster_passages(root, "tr-all-v1-24-c467076", n_buckets=16, storage_options=IMPRESSO_STORAGEOPT)
assert len(df) == 33
```

### 5.3 Full run

```bash
PYTHONPATH=. python scripts/compile_cluster_passages.py \
    --log-file=logs/compile_full.log \
    --n-buckets=256 --n-workers=8 \
    --output-bucket=<bucket> --output-dir=<prefix>
```

- Input: all 4,297 passage files. Expect tens of minutes to an hour on 8 workers and tens of GB of output (not yet measured).
- Use 256 buckets for the full corpus (~100–200 MB per bucket). With 16 buckets a single-cluster read from S3 took ~7 s; it scales with bucket size.
- Readers must use the same `n_buckets` as the writer; record it with the output.
- `--min-cluster-size` / `--min-time-delta` (OR-combined) restrict the view, e.g. to monster candidates.

### 5.4 Checks after the run

- Log line `Wrote cluster summary: N clusters, M with n_passages_found != cluster_size.` For a full run `M` must be 0; otherwise a warning is logged.
- Spot-check a few clusters with `read_cluster_passages` against `tr_clusters`.

### 5.5 Options

| Flag | Default | Meaning |
| :--- | :--- | :--- |
| `--s3-bucket` | `41-processed-data-staging` | Input bucket |
| `--passage-input` | `textreuse/textreuse_passim_v1-0-0/results/tr_passages` | Input prefix (`<NP>/*.jsonl.bz2` below it) |
| `--output-bucket` | same as `--s3-bucket` | Output bucket |
| `--output-dir` | `…/results/tr_clusters_with_passages` | Output prefix (override it, see section 1) |
| `--local-output` | – | Write to a local directory instead of S3 |
| `--n-buckets` | 256 | Number of cluster hash buckets |
| `--titles` | all | Comma-separated newspaper codes |
| `--max-files` | 0 (all) | Read only the first N files |
| `--min-cluster-size`, `--min-time-delta` | 0 | Keep clusters with size ≥ N **or** span ≥ D days |
| `--n-workers` | 8 | Local Dask workers |

### 5.6 Re-running

Parquet output is not cleaned up automatically. Before re-running into the same prefix, delete it (sandbox) or use a new prefix; otherwise files of the previous run may remain next to the new ones.

---

## 6. Troubleshooting

| Symptom | Cause | Fix |
| :--- | :--- | :--- |
| `MissingContentLength` on `UploadPart` when writing to S3 | botocore ≥ 1.36 sends CRC checksums by default; the Switch object store rejects them | Set `AWS_REQUEST_CHECKSUM_CALCULATION=when_required` and `AWS_RESPONSE_CHECKSUM_VALIDATION=when_required` (done inside `compile_cluster_passages.py`) |
| `ValueError: too many values to unpack` in `fixed_s3fs_glob` | `impresso_essentials.fixed_s3fs_glob` supports a single `*` | Use `s3fs.S3FileSystem(...).glob` (done in the compile script) |
| `ArrowInvalid: Could not convert <object object …>` when writing Parquet | Dask meta with untyped `object` columns | Use explicit dtypes (`string`, `int64`, …) |
| `Variables SE_ACCESS_KEY … were not found` | No `.env` in the working directory | Run from the repo root or export the variables |
| Worker memory pressure during the shuffle | Too few workers / too little scratch | Fewer workers with more memory each; fast `DASK_TEMPORARY_DIRECTORY` |
| Cluster lookup in the notebook is slow | Scans all `tr_clusters` files | Read from the cluster-passage view instead |

The Dask dashboard of the local cluster is printed in the log (`Dask dashboard: http://127.0.0.1:8787/status`).

---

## 7. Refinement Pipeline (`dask_orchestration_refinement.py`) — Remaining Open Items

The pipeline runs on the cluster-passage Parquet view with `--max-gap-days=45`, `--min-tokens=6`, `SE_*` credential fallback, `max_episode_size=500` sampling in Louvain community detection, cross-episode linking, and unlinked singleton removal. Remaining items before production indexing:

1. Per-cluster exceptions are written into the output stream with `processing_error` without an aggregate error count at the end of a bucket run.
2. Output records embed full passage dicts (for inspection and stats) and must be projected back to the Solr indexer shapes before production ingestion (section 8).

---

## 8. Compatibility with the Solr Indexer

`impresso-pyindexing` (`impresso_solr/solr_importers/textreuse.py`) reads the published data directly:

- **Cluster documents** (`build_cluster_doc`) require `id`, `min_date`, `max_date`, `cluster_size`, `time_delta`, `newspapers`, `passages` (list of `<ci_id>@<begin>:<end>` strings), `doc_ids`, `lexical_overlap`.
- **Passage documents** (`build_passage_doc`) require `id`, `ci_id` (six `-`-separated parts), `date`, `begin`, `end`, `pages` (with `seq` and region `coords`), `text`, optional `title`, `cluster_id`, `cluster_size`, `cluster_lexial_overlap` (sic), `cluster_time_delta`, `connected_clusters`, `n_connected_clusters`.
- **Main index** cluster assignment comes from `tr_doc_cluster_index` (`docid`, `clusters` as a stringified list).

Refined output intended for indexing must reproduce these record shapes, with all cluster statistics recomputed per sub-cluster, plus updated `cluster_id` / `connected_clusters` on passages. No Solr schema change is needed unless new fields (e.g. `parent_cluster_id`) are to be searchable; that requires agreement with the indexing team.

---

## 9. Checklist

- [ ] `.env` with `SE_*` credentials in the working directory.
- [ ] `PYTHONPATH=. pytest tests/` passes.
- [ ] Smoke test (5.1) and sandbox validation (5.2) pass.
- [ ] Output location for the full view agreed (section 1).
- [ ] Full view built with 256 buckets; no incomplete clusters reported.
- [ ] `dask_orchestration_refinement.py` adapted to the view and its issues (section 7) resolved before any production refinement run.

---

## 10. ScienceCluster Slurm Execution (2026-11-14)

Full-corpus refinement on UZH ScienceCluster (`130-component-sandbox`):

1. **Compile 256-bucket Parquet view** (`submit_compile.sbatch`, 16 workers, 64 GB, ~8 min, 12 GB Parquet):
   ```bash
   sbatch submit_compile.sbatch
   ```
2. **Refine all 256 buckets in parallel** (`submit_refinement.sbatch`, `--array=0-255%32`, ~5 min/bucket):
   ```bash
   sbatch --array=0-255%32 submit_refinement.sbatch
   ```
   - Both `compile_cluster_passages.py` and `dask_orchestration_refinement.py` set `dask.config.set({"temporary-directory": tmp_dir})` from `DASK_TEMPORARY_DIRECTORY` / `TMPDIR` so Dask's scheduler and workers use `/scratch/$USER/dask-tmp/...` on compute nodes.
3. **Compute corpus-wide statistics** (`submit_stats.sbatch`, `scripts/compute_refined_stats.py` streaming `.jsonl.bz2` with `ProcessPoolExecutor`):
   ```bash
   sbatch submit_stats.sbatch
   ```
4. **Inspect results locally**:
   - Gradio visualizer: `set -a && source .env && set +a && PYTHONPATH=. python scripts/app_cluster_viz.py` (reads `refined_clusters_b<N>-0.jsonl.bz2`, displays Lexical Overlap deltas, boundary trimming, and reversible medoid reference).
   - Intact Cluster Trimming Report: `set -a && source .env && set +a && PYTHONPATH=. python3 scripts/generate_intact_trim_html.py` → `intact_cluster_trimming_examples.html` (visualizes boundary trimming within non-split clusters, coverage medoids, and lexical overlap before/after).
   - General HTML report: `set -a && source .env && set +a && python3 scripts/generate_before_after_html.py` → `before_after_examples.html`.
