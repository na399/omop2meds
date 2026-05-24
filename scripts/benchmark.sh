#!/usr/bin/env bash
# Benchmark DuckDB streaming vs Parquet cache vs Vortex cache conversion.
#
# Usage:
#   ./scripts/benchmark.sh
#   DUCKDB=/path/to/omop.duckdb EVENT_SCHEMA=cdm ./scripts/benchmark.sh
#   BUILD_CACHE=0 ./scripts/benchmark.sh   # skip cache build, reuse existing caches
#
# Requires: omop2meds on PATH (or set OMOP2MEDS=/path/to/omop2meds)

set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

DUCKDB="${DUCKDB:-${OMOP2MEDS_SYNPUF_DUCKDB:-/Users/na399/GitHub/synpuf.duckdb}}"
EVENT_SCHEMA="${EVENT_SCHEMA:-main}"
VOCAB_SCHEMA="${VOCAB_SCHEMA:-$EVENT_SCHEMA}"
THREADS="${THREADS:-32}"
PARTITIONS="${PARTITIONS:-512}"
BUCKETS="${BUCKETS:-512}"
BUILD_CACHE="${BUILD_CACHE:-1}"

BENCH_ROOT="${BENCH_ROOT:-output/benchmark}"
CACHE_PARQUET="${CACHE_PARQUET:-$BENCH_ROOT/cache_parquet}"
CACHE_VORTEX="${CACHE_VORTEX:-$BENCH_ROOT/cache_vortex}"
OUT_DUCKDB="${OUT_DUCKDB:-$BENCH_ROOT/MEDS_duckdb}"
OUT_PARQUET="${OUT_PARQUET:-$BENCH_ROOT/MEDS_parquet_cache}"
OUT_VORTEX="${OUT_VORTEX:-$BENCH_ROOT/MEDS_vortex_cache}"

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
    --cache-dir "$CACHE_PARQUET" --format parquet --partitions "$PARTITIONS" \
    --threads "$THREADS" --overwrite >/dev/null

  echo "" >&2
  echo "==> building Vortex cache" >&2
  run_timed "cache vortex" "$OMOP2MEDS" cache-duckdb \
    --duckdb "$DUCKDB" --event-schema "$EVENT_SCHEMA" --vocab-schema "$VOCAB_SCHEMA" \
    --cache-dir "$CACHE_VORTEX" --format vortex --partitions "$PARTITIONS" \
    --threads "$THREADS" --overwrite >/dev/null
else
  echo "" >&2
  echo "==> skipping cache build (BUILD_CACHE=0)" >&2
fi

MS_DUCKDB=$(run_timed "convert: DuckDB streaming (no cache)" \
  "${COMMON_CONVERT[@]}" --out "$OUT_DUCKDB")

MS_PARQUET=$(run_timed "convert: Parquet cache" \
  "${COMMON_CONVERT[@]}" --out "$OUT_PARQUET" \
  --cache-dir "$CACHE_PARQUET" --cache-format parquet --cache-partitions "$PARTITIONS")

MS_VORTEX=$(run_timed "convert: Vortex cache (reads Parquet shadows)" \
  "${COMMON_CONVERT[@]}" --out "$OUT_VORTEX" \
  --cache-dir "$CACHE_VORTEX" --cache-format vortex --cache-partitions "$PARTITIONS")

echo ""
echo "=============================="
echo "Summary (conversion only, ms)"
echo "=============================="
printf "  %-28s %s\n" "DuckDB streaming" "$MS_DUCKDB"
printf "  %-28s %s\n" "Parquet cache" "$MS_PARQUET"
printf "  %-28s %s\n" "Vortex cache" "$MS_VORTEX"
echo ""
echo "Note: Parquet and Vortex conversion times should be similar — both read Parquet shadow shards."
echo "      Vortex adds cost at cache-build time (vx convert sidecars), not at conversion time."
echo ""
echo "Optional single-table cache read benchmark:"
echo "  $OMOP2MEDS benchmark-vortex --duckdb $DUCKDB --event-schema $EVENT_SCHEMA --partitions $PARTITIONS --threads $THREADS"
