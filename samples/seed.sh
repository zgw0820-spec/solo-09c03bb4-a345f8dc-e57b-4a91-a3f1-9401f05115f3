#!/bin/sh
# Seed samples/ into a running stack (web UI on :8000) so a duty operator can
# click around immediately. Usage: ./samples/seed.sh [base_url] [capture_id]
set -eu
BASE="${1:-http://localhost:8000}"
CAP="${2:-demo}"

up() { # core start end gaps file
  echo "-> cpu $1  [$2, $3)  gaps=${4:--}"
  curl -sS -f -X POST "$BASE/api/captures/$CAP/segments" \
    -F "core=$1" -F "covered_start=$2" -F "covered_end=$3" -F "gaps=$4" \
    -F "file=@$5;type=text/csv" >/dev/null
}

up 0 0 8 ""  "$(dirname "$0")/core0_full.csv"
# core 1 arrives with the 2.10-3.20 span declared as dropped records
up 1 0 8 "2.1-3.2" "$(dirname "$0")/core1_full.csv"
echo "Seeded capture '$CAP'. Query example:"
echo "  $BASE/api/captures/$CAP/waits?thread=worker&ts=5.3"
echo "  (expect needs_review / lost-records)"
echo "Then patch the hole:"
echo "  curl -F core=1 -F covered_start=2.1 -F covered_end=3.2 -F gaps= \\"
echo "       -F file=@$(dirname "$0")/core1_patch_2.1-3.2.csv \\"
echo "       $BASE/api/captures/$CAP/segments"
echo "  or replace the whole core-1 span with core1_replacement.csv (0..8)."
echo "  After either: waits?thread=worker&ts=5.3 -> timed, 4600 ms."
