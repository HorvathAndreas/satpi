#!/usr/bin/env bash
# Combine the IQ recordings of one pass from satpi5 (local) and satpi7.
#
#   scripts/xcorr_pass.sh 2026-12-27_08-0        # prefix of the pass id
#
# Waits until both recordings are complete, decimates them on their own
# station, fetches the satpi7 stream, runs bin/iq_combine.py and decodes
# the single-station and the combined stream with SatDump.
set -euo pipefail

PREFIX="$1"
REMOTE="${2:-satpi7.local}"
BASE="$(cd "$(dirname "$0")/.." && pwd)"
IQ="$BASE/results/iq"
OUT="$IQ/xc/$PREFIX"
TOOL="$BASE/bin/iq_combine.py"
mkdir -p "$OUT"

echo "waiting for the recordings of $PREFIX ..."
for _ in $(seq 240); do
    LOCAL="$(ls "$IQ"/"$PREFIX"*.cu8.json 2>/dev/null | head -1 || true)"
    RFILE="$(ssh -o ConnectTimeout=10 "$REMOTE" "ls ~/satpi/results/iq/${PREFIX}*.cu8.json 2>/dev/null | head -1" || true)"
    [[ -n "$LOCAL" && -n "$RFILE" ]] && break
    sleep 30
done
[[ -n "${LOCAL:-}" && -n "${RFILE:-}" ]] || { echo "recordings not found"; exit 1; }
LOCAL="${LOCAL%.json}"; RFILE="${RFILE%.json}"
echo "local:  $LOCAL"
echo "remote: $RFILE"

ssh "$REMOTE" "cat '$RFILE.json'" > "$OUT/ch2.cs16.json"
ssh "$REMOTE" "nice python3 - decimate '$RFILE' -" < "$TOOL" > "$OUT/ch2.cs16" &
nice python3 "$TOOL" decimate "$LOCAL" "$OUT/ch1.cs16"
wait

cd "$OUT"
nice python3 "$TOOL" combine ch1.cs16 ch2.cs16 pass 2>&1 | tee combine.log

for k in ch1 ch2 gevd; do
    rm -rf "dec_$k"
    satdump meteor_m2-x_lrpt baseband "pass.$k.cs16" "dec_$k" \
        --samplerate 300000 --baseband_format cs16 > "dec_$k.log" 2>&1 || true
    echo "$k: CADU bytes $(stat -c %s "dec_$k"/*.cadu 2>/dev/null || echo 0)"
done | tee decode.log
