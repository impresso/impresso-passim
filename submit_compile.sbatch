#!/bin/bash
#SBATCH --job-name=compile_passages
#SBATCH --output=logs/compile_%j.out
#SBATCH --error=logs/compile_%j.err
#SBATCH --cpus-per-task=16
#SBATCH --mem=64G
#SBATCH --time=06:00:00

set -euo pipefail
mkdir -p logs

source ~/scratch/venv/bin/activate
set -a; source .env; set +a

export DASK_TEMPORARY_DIRECTORY="/scratch/$USER/dask-tmp/compile_${SLURM_JOB_ID}"
export TMPDIR="$DASK_TEMPORARY_DIRECTORY"
mkdir -p "$DASK_TEMPORARY_DIRECTORY"

python scripts/compile_cluster_passages.py \
  --log-file="logs/compile_${SLURM_JOB_ID}.log" \
  --s3-bucket=41-processed-data-staging \
  --output-bucket=130-component-sandbox \
  --output-dir=textreuse/textreuse_passim_v1-0-0/tr_clusters_with_passages \
  --n-buckets=256 \
  --n-workers=16
