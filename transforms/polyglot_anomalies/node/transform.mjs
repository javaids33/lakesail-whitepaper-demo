// Outlier detector in pure Node.js (zero dependencies), matching Rust WASM & Sail SQL.
import fs from "node:fs";
import path from "node:path";

const LIMIT = 2.0;
const lines = fs
  .readFileSync(path.join(process.env.IN_DIR, "readings.jsonl"), "utf8")
  .split("\n")
  .filter(Boolean);

const rows = lines.map((line) => JSON.parse(line));
const stats = new Map();
for (const r of rows) {
  const s = stats.get(r.sensor) ?? [0, 0, 0];
  s[0] += 1;
  s[1] += r.value;
  s[2] += r.value * r.value;
  stats.set(r.sensor, s);
}

for (const r of rows) {
  const [n, sum, sq] = stats.get(r.sensor);
  const mean = sum / n;
  const sd = Math.sqrt(Math.max(0, sq / n - mean * mean));
  const score = sd > 0 ? Math.abs(r.value - mean) / sd : 0;
  if (score > LIMIT) {
    process.stdout.write(
      JSON.stringify({
        reading_id: r.reading_id,
        sensor: r.sensor,
        value: r.value,
        z_score: Math.round(score * 100) / 100,
      }) + "\n"
    );
  }
}
