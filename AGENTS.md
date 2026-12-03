# AGENTS.md

Guidance for coding agents working in this repository.

## Purpose

Post-processing of the impresso historical newspaper corpus after text-reuse detection with [passim](https://github.com/dasmiq/passim): boilerplate filtering, cluster/passage formatting, and post-hoc refinement of "monster" clusters and passage boundaries. Data lives on S3 (Switch Cloud), e.g. `s3://41-processed-data-staging/textreuse/`.

## Layout

- `scripts/` — all pipeline code (standalone scripts, imported by tests via `sys.path`):
  - `filter_boilerplate.py`, `postprocess_boilerplate.py`, `launch_filter.sh` — pre-passim boilerplate removal (Dask + S3).
  - `postprocess_textreuse_clusters.py` — cluster records, `lexicaloverlap` (mean pairwise Jaccard, deterministic sampling).
  - `postprocess_textreuse_passages.py` — passage records, uses medoid alignment refinement.
  - `passages_by_title_year.py` — regroup passages by title/year.
  - `post_hoc_clustering.py` — temporal-gap bisection + Louvain communities on a shared-word-run (longest contiguous match) graph.
  - `alignment_refinement.py` — two-phase alignment: collinear exact anchors, then OCR-tolerant gap matching.
  - `postprocess_passim.py` — **unified single-stage post-processing pipeline** reading raw passim `out.json/`, running 45-day refinement + Louvain + cross-episode linking + 2-phase medoid alignment, and emitting Solr-ready `tr_clusters/`, `tr_passages/` (preserving `pages`/`coords`), and `tr_doc_cluster_index/`.
  - `compile_cluster_passages.py` — regroups `tr_passages` into a cluster-centric Parquet view (bucketed by `crc32(cluster_id)`); input for refinement.
  - `dask_orchestration_refinement.py` — distributed refinement pipeline reading the cluster-passage Parquet view (per-bucket or full), recomputing sub-cluster metadata, applying medoid alignment, and linking cross-episode sub-clusters.
  - `link_cross_episode_clusters.py` — links sub-clusters sharing `parent_cluster_id` via medoid contiguous text overlap.
  - `compute_refined_stats.py` — streams refined `.jsonl.bz2` outputs on S3 to compute corpus-wide summary statistics.
- `tests/` — pytest suite; `conftest.py` mocks `dask`, `impresso_commons`, `impresso_essentials`, `docopt`, so unit tests run without them.
- `notebooks/` — exploration; `explore_cluster_refinement.ipynb` is the current end-to-end demo (cluster `c307`).
- `sample_data/` — small fixtures (`sample_monster_cluster_c307.json`, passim schema, sample JSONL).
- Docs: `REFINEMENT_SUMMARY.md` (executive summary & full-corpus results), `CLUSTER_REFINEMENT_README.md` (method), `HOWTO.md` (ops runbook).
- Data model of the S3 inputs (`tr_clusters`, `tr_passages`, `tr_doc_cluster_index`, ID formats): `CLUSTER_REFINEMENT_README.md` section 2. Outputs meant for indexing must match the impresso-pyindexing record shapes (`HOWTO.md` section 8).

## Commands

```bash
pip install -r requirements.txt     # or: pipenv install
pytest tests/                       # unit tests
pytest tests/ --ignore=tests/test_s3_integration.py   # offline only
```

`test_s3_integration.py` needs S3 credentials in `.env`; it skips if absent.

## Conventions

- Python with type hints; keep scripts runnable as CLIs (docopt/argparse entry points via `main()`).
- Add/adjust tests in `tests/` for any change to refinement or metric logic; prefer `sample_data/` fixtures over live S3.
- Algorithms must stay deterministic (seeded sampling, stable ordering) — outputs are compared across runs.
- Keep docs in sync: method changes → `CLUSTER_REFINEMENT_README.md`; operational/config changes → `HOWTO.md`. GitHub math: escape underscores in KaTeX.
- Conventional commit messages (`feat:`, `fix:`, `docs:`, `refactor(notebook):`, `test:`).

## Cautions

- Never write to production S3 buckets from tests or notebooks; read-only access unless explicitly asked.
- Test writes go to `s3://130-component-sandbox/textreuse/…`. S3 writes with botocore ≥ 1.36 need `AWS_REQUEST_CHECKSUM_CALCULATION=when_required` (Switch rejects default checksums).
- Never commit `.env` or credentials.
- Don't commit generated artifacts (visualization HTML, logs, `.ipynb_checkpoints/`) unless asked — several are already tracked by mistake.
- Notebook outputs can be large; clear them before committing unless they serve as documentation.
