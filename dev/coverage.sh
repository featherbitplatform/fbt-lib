#!/usr/bin/env bash
# Line coverage with cargo-llvm-cov: an HTML report plus a shields.io
# endpoint badge JSON, written into the given output directory. CI
# (.github/workflows/coverage.yml) runs this and publishes the output on
# GitHub Pages (.github/workflows/pages.yml).
#
# Usage:
#   bash dev/coverage.sh <out-dir>                          # run the suite once, write <out-dir>/html/ + badge.json
#   bash dev/coverage.sh --badge <percent> <out-dir> [label]  # write badge.json only, no tests (for checks)
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "$0")/.." && pwd)"

# Round a percent to one decimal (the badge's <P> format).
round1() { awk -v p="$1" 'BEGIN { printf "%.1f", p }'; }

# Percent (one decimal) -> shields.io colour.
badge_color() {
  awk -v p="$1" 'BEGIN {
    if (p >= 90)      print "brightgreen"
    else if (p >= 80) print "green"
    else if (p >= 70) print "yellowgreen"
    else if (p >= 60) print "yellow"
    else if (p >= 50) print "orange"
    else              print "red"
  }'
}

# Rounds the percent to one decimal, maps it to a colour and writes the
# shields.io endpoint badge JSON. Prints the rounded percent on stdout, or
# `unknown` when the percent is not a plain number (empty or odd report:
# jq yields `null`), in which case the badge reads unknown/lightgrey.
write_badge() { # write_badge <percent> <out-dir> <label>
  local percent="$1" out_dir="$2" label="$3" rounded color
  mkdir -p "$out_dir"
  if ! is_percent "$percent"; then
    printf '{"schemaVersion":1,"label":"%s","message":"unknown","color":"lightgrey"}\n' \
      "$label" >"$out_dir/badge.json"
    printf '%s\n' "unknown"
    return 0
  fi
  rounded="$(round1 "$percent")"
  color="$(badge_color "$rounded")"
  printf '{"schemaVersion":1,"label":"%s","message":"%s%%","color":"%s"}\n' \
    "$label" "$rounded" "$color" >"$out_dir/badge.json"
  printf '%s\n' "$rounded"
}

# True when the argument is a plain percent number (digits with an optional
# decimal part) rather than `null` or anything else awk would compare as a
# string.
is_percent() { [[ "$1" =~ ^[0-9]+(\.[0-9]+)?$ ]]; }

# Metric for the step summary: one decimal when the percent is a plain
# number, `unknown` otherwise (never calls round1 on a non-number).
summary_metric() {
  if is_percent "$1"; then round1 "$1"; else printf '%s\n' "unknown"; fi
}

# One summary bullet: "- <name>: <P>%" or "- <name>: unknown".
summary_line() { # summary_line <name> <percent>
  local metric; metric="$(summary_metric "$2")"
  if [ "$metric" = "unknown" ]; then
    printf -- '- %s: unknown\n' "$1"
  else
    printf -- '- %s: %s%%\n' "$1" "$metric"
  fi
}

# The usage lines, shared by the count checks and require_out_dir.
USAGE_BADGE="bash dev/coverage.sh --badge <percent> <out-dir> [label]"
USAGE_RUN="bash dev/coverage.sh <out-dir>"

# Rejects an empty out-dir argument: "" would resolve to "$PWD/", and the
# report and badge would then land in whatever directory the caller happens
# to be in.
require_out_dir() { # require_out_dir <out-dir> <usage>
  [ -n "$1" ] || { printf 'usage: %s\n' "$2" >&2; exit 2; }
}

if [ "${1:-}" = "--badge" ]; then
  { [ "$#" -eq 3 ] || [ "$#" -eq 4 ]; } \
    || { echo "usage: $USAGE_BADGE" >&2; exit 2; }
  require_out_dir "$3" "$USAGE_BADGE"
  write_badge "$2" "$3" "${4:-coverage}" >/dev/null
  exit 0
fi

[ "$#" -eq 1 ] || { echo "usage: $USAGE_RUN" >&2; exit 2; }
require_out_dir "$1" "$USAGE_RUN"
OUT_DIR="$1"
case "$OUT_DIR" in
  /*) ;;
  *) OUT_DIR="$PWD/$OUT_DIR" ;;
esac

cd "$REPO_ROOT"

if ! command -v cargo >/dev/null 2>&1 || ! cargo llvm-cov --version >/dev/null 2>&1; then
  echo "cargo-llvm-cov is missing: install it (cargo install cargo-llvm-cov --locked)" >&2
  exit 2
fi
if ! command -v jq >/dev/null 2>&1; then
  echo "jq is missing: install it first" >&2
  exit 2
fi

# One test run, mirroring what CI tests (`cargo test --workspace`);
# cargo-llvm-cov writes the HTML report into <out-dir>/html/. Unlike that
# command it runs no doctests (`--doctests` needs nightly), so a line only a
# doctest exercises counts as uncovered, and the number is measured on Linux
# only.
cargo llvm-cov --workspace --locked --html --output-dir "$OUT_DIR"

# Totals from the same run, without re-running the tests.
report="$(cargo llvm-cov report --json --summary-only)"
lines="$(jq -r '.data[0].totals.lines.percent' <<<"$report")"
functions="$(jq -r '.data[0].totals.functions.percent' <<<"$report")"
regions="$(jq -r '.data[0].totals.regions.percent' <<<"$report")"

rounded="$(write_badge "$lines" "$OUT_DIR" "coverage")"
if [ "$rounded" = "unknown" ]; then
  echo "line coverage: unknown"
else
  echo "line coverage: ${rounded}%"
fi

if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then
  {
    echo "## Coverage (cargo-llvm-cov)"
    echo
    summary_line lines "$lines"
    summary_line functions "$functions"
    summary_line regions "$regions"
  } >>"$GITHUB_STEP_SUMMARY"
fi
