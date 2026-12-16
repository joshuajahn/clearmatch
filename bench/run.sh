#!/usr/bin/env bash
# Reproduce every number in the README. Usage: bench/run.sh
set -euo pipefail
cd "$(dirname "$0")/.."
cargo build --release -q
B=target/release/clearmatch
OUT=bench/results
mkdir -p "$OUT"

echo "## Throughput / latency (default workload, 200k trades)"
$B bench --trades 200000 --reps 5 --durable --json "$OUT/default.json" 2>/dev/null
echo
echo "## Throughput / latency (clean workload, 200k trades)"
$B bench --trades 200000 --reps 5 --clean --json "$OUT/clean.json" 2>/dev/null
echo
echo "## Accuracy (default workload, 5 seeds x 100k trades)"
for s in 1 2 3 4 5; do
  $B eval --trades 100000 --seed "$s" > "$OUT/eval-seed$s.txt"
  grep -E "FALSE MATCHES|false breaks|recall|precision|right break" "$OUT/eval-seed$s.txt" | tr -s ' ' | tr '\n' ' '; echo
done
echo
echo "## Book-density sweep, economic matching only (ref-rate 0), 30k trades"
printf "%-28s %10s %10s %8s %8s %10s\n" workload keys match% falseM ambig ev/s
for sa in "200 50" "100 25" "50 10" "20 5" "5 2"; do
  set -- $sa
  r=$($B eval --trades 30000 --symbols "$1" --accounts "$2" --ref-rate 0)
  m=$(echo "$r" | awk '/^    matched/{print $3}')
  e=$(echo "$r" | awk '/expected to match/{print $5}')
  fm=$(echo "$r" | awk '/FALSE MATCHES/{print $4}')
  am=$(echo "$r" | awk '/ambiguous/{print $4}')
  t=$($B bench --trades 30000 --reps 1 --symbols "$1" --accounts "$2" --ref-rate 0 2>/dev/null | awk '/throughput/{print $3}')
  printf "%-28s %10s %9.1f%% %8s %8s %10s\n" "symbols=$1 accounts=$2" $(( $1 * $2 * 2 )) "$(echo "100*$m/$e" | bc -l)" "$fm" "$am" "$t"
done | tee "$OUT/density.txt"
echo
echo "## Crash recovery with real process aborts"
$B crash-test --trades 50000 --crashes 8 --dir /tmp/clearmatch-crashtest 2>/dev/null | tee "$OUT/crashtest.txt"
