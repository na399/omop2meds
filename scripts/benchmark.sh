#!/usr/bin/env bash
# Benchmark DuckDB streaming vs Parquet cache conversion.
#
# Usage:
#   ./scripts/benchmark.sh
#   DUCKDB=data/omop.duckdb EVENT_SCHEMA=cdm ./scripts/benchmark.sh
#   BUILD_CACHE=0 ./scripts/benchmark.sh   # skip cache build, reuse existing caches
#
# Requires: omop2meds on PATH (or set OMOP2MEDS=/path/to/omop2meds)

set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

DUCKDB="${DUCKDB:-${OMOP2MEDS_SYNPUF_DUCKDB:-data/synpuf.duckdb}}"
EVENT_SCHEMA="${EVENT_SCHEMA:-main}"
VOCAB_SCHEMA="${VOCAB_SCHEMA:-$EVENT_SCHEMA}"
THREADS="${THREADS:-32}"
PARTITIONS="${PARTITIONS:-512}"
BUCKETS="${BUCKETS:-512}"
BUILD_CACHE="${BUILD_CACHE:-1}"

BENCH_ROOT="${BENCH_ROOT:-output/benchmark}"
CACHE_PARQUET="${CACHE_PARQUET:-$BENCH_ROOT/cache_parquet}"
OUT_DUCKDB="${OUT_DUCKDB:-$BENCH_ROOT/MEDS_duckdb}"
OUT_PARQUET="${OUT_PARQUET:-$BENCH_ROOT/MEDS_parquet_cache}"

OMOP2MEDS="${OMOP2MEDS:-omop2meds}"
if ! command -v "$OMOP2MEDS" >/dev/null 2>&1; then
  if [[ -x "$ROOT/target/release/omop2meds" ]]; then
    OMOP2MEDS="$ROOT/target/release/omop2meds"
  elif [[ -x "$ROOT/target/debug/omop2meds" ]]; then
    OMOP2MEDS="$ROOT/target/debug/omop2meds"
  else
    echo "error: omop2meds not found; build with: cargo build -p omop2meds --release" >&2
    exit 1
  fi
fi

if [[ ! -f "$DUCKDB" ]]; then
  echo "error: DuckDB file not found: $DUCKDB" >&2
  exit 1
fi

mkdir -p "$BENCH_ROOT"

elapsed_ms() {
  local start=$1 end=$2
  echo $(( (end - start) ))
}

run_timed() {
  local label=$1
  shift
  echo "" >&2
  echo "==> $label" >&2
  echo "    $*" >&2
  local start end ms
  start=$(date +%s)
  "$@"
  end=$(date +%s)
  ms=$(elapsed_ms "$start" "$end")
  echo "    elapsed_s=$((end - start)) elapsed_ms=$ms" >&2
  echo "$ms"
}

COMMON_CONVERT=(
  "$OMOP2MEDS" convert-duckdb
  --duckdb "$DUCKDB"
  --event-schema "$EVENT_SCHEMA"
  --vocab-schema "$VOCAB_SCHEMA"
  --dataset-name benchmark
  --dataset-version "$(date +%Y%m%d)"
  --split-strategy random
  --buckets "$BUCKETS"
  --threads "$THREADS"
  --overwrite
)

echo "omop2meds benchmark"
echo "  duckdb=$DUCKDB"
echo "  schema=$EVENT_SCHEMA / $VOCAB_SCHEMA"
echo "  threads=$THREADS partitions=$PARTITIONS buckets=$BUCKETS"
echo "  bench_root=$BENCH_ROOT"
echo "  binary=$OMOP2MEDS"

"$OMOP2MEDS" inspect-duckdb --duckdb "$DUCKDB" --event-schema "$EVENT_SCHEMA" --vocab-schema "$VOCAB_SCHEMA" | head -20

if [[ "$BUILD_CACHE" == "1" ]]; then
  echo "" >&2
  echo "==> building Parquet cache" >&2
  run_timed "cache parquet" "$OMOP2MEDS" cache-duckdb \
    --duckdb "$DUCKDB" --event-schema "$EVENT_SCHEMA" --vocab-schema "$VOCAB_SCHEMA" \
    --cache-dir "$CACHE_PARQUET" --partitions "$PARTITIONS" \
    --threads "$THREADS" --overwrite >/dev/null

else
  echo "" >&2
  echo "==> skipping cache build (BUILD_CACHE=0)" >&2
fi

MS_DUCKDB=$(run_timed "convert: DuckDB streaming (no cache)" \
  "${COMMON_CONVERT[@]}" --out "$OUT_DUCKDB")

MS_PARQUET=$(run_timed "convert: Parquet cache" \
  "${COMMON_CONVERT[@]}" --out "$OUT_PARQUET" \
  --cache-dir "$CACHE_PARQUET" --cache-partitions "$PARTITIONS")

echo ""
echo "=============================="
echo "Summary (conversion only, ms)"
echo "=============================="
printf "  %-28s %s\n" "DuckDB streaming" "$MS_DUCKDB"
printf "  %-28s %s\n" "Parquet cache" "$MS_PARQUET"
