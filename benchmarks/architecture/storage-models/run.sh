#!/usr/bin/env bash
# Runs the whole matrix of protocol.md. Finished cells are skipped, so an
# interrupted run resumes when the script is started again.
# Usage (from the repository root): benchmarks/architecture/storage-models/run.sh [stage...]
# Stages: correctness core100k factors durability core1m (default: all, in that order).
set -euo pipefail

export GOCACHE="$PWD/.gocache" GOFLAGS=-buildvcs=false GOTOOLCHAIN=go1.26.0+auto
OUT=benchmarks/architecture/storage-models/results
SLICES=A-slice,B,C,C-expr,J

mkdir -p build
go build -o build/forma-tools ./cmd/tools
go build -o build/storage-models ./benchmarks/architecture/storage-models
sm() { build/storage-models "$@" -tools build/forma-tools -out "$OUT"; }

stages=("$@")
[ ${#stages[@]} -eq 0 ] && stages=(correctness core100k factors durability core1m)

for stage in "${stages[@]}"; do
  case "$stage" in
    correctness) sm correctness ;;
    core100k)    sm bench -n 100000 -attrs 20,50,100 -reps 3 ;;
    factors)
      for factor in "-density 0.1" "-density 0.9" "-bound 4" "-bound 12" "-arrays" "-zipf"; do
        # shellcheck disable=SC2086 # the factor is a flag and its value
        sm bench -n 100000 -attrs 50 -reps 3 -candidates "$SLICES" $factor
      done ;;
    durability)  sm bench -n 100000 -attrs 50 -reps 1 -sync on ;;
    core1m)      sm bench -n 1000000 -attrs 20,50,100 -reps 3 -candidates "$SLICES" ;;
    *) echo "unknown stage $stage" >&2; exit 2 ;;
  esac
done
