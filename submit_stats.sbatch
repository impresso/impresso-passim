#!/bin/bash
#SBATCH --job-name=refined_stats
#SBATCH --output=logs/stats_%j.out
#SBATCH --error=logs/stats_%j.err
#SBATCH --cpus-per-task=16
#SBATCH --mem=32G
#SBATCH --time=00:30:00

set -euo pipefail
mkdir -p logs

source ~/scratch/venv/bin/activate
set -a; source .env; set +a

export DASK_TEMPORARY_DIRECTORY="/scratch/$USER/dask-tmp/stats_${SLURM_JOB_ID}"
export TMPDIR="$DASK_TEMPORARY_DIRECTORY"
mkdir -p "$DASK_TEMPORARY_DIRECTORY"

PYTHONPATH=. python scripts/compute_refined_stats.py \
  --n-workers=16 \
  --output="logs/refined_stats_${SLURM_JOB_ID}.json"
