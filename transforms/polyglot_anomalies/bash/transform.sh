#!/usr/bin/env bash
set -euo pipefail
# Outlier detector in POSIX awk (zero dependencies), matching Rust WASM, Python, Node, and Sail SQL.
awk -F'\t' '
BEGIN { OFS="\t"; print "reading_id", "sensor", "value", "z_score" }
NR == 1 { next }
{
  i = NR - 1
  rid[i] = $1; sen[i] = $2; raw[i] = $3; val[i] = $3 + 0
  n[$2]++; sum[$2] += val[i]; sq[$2] += val[i] * val[i]
}
END {
  for (j = 1; j <= NR - 1; j++) {
    s = sen[j]
    mean = sum[s] / n[s]
    var = sq[s] / n[s] - mean * mean
    if (var < 0) var = 0
    sd = sqrt(var)
    diff = val[j] - mean
    if (diff < 0) diff = -diff
    score = (sd > 0) ? diff / sd : 0
    if (score > 2.0) {
      z = int(score * 100 + 0.5) / 100
      printf "%s\t%s\t%s\t%.2f\n", rid[j], s, raw[j], z
    }
  }
}
' "$IN_DIR/readings.tsv"
