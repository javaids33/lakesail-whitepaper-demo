"""Outlier detector in Python using the exact Arrow IPC contract as the Rust WASM transform."""
import math
import os
import sys
from collections import defaultdict

import pyarrow as pa
import pyarrow.ipc as ipc

LIMIT = 2.0


def main() -> None:
    in_path = os.path.join(os.environ["IN_DIR"], "readings.arrow")
    with pa.OSFile(in_path, "rb") as f, ipc.open_stream(f) as reader:
        tbl = reader.read_all()

    rows = list(zip(
        tbl["reading_id"].to_pylist(),
        tbl["sensor"].to_pylist(),
        tbl["value"].to_pylist(),
    ))
    stats = defaultdict(lambda: [0.0, 0.0, 0.0])
    for _, sensor, val in rows:
        s = stats[sensor]
        s[0] += 1.0
        s[1] += val
        s[2] += val * val

    ids, sensors, values, scores = [], [], [], []
    for rid, sensor, val in rows:
        n, total, sq = stats[sensor]
        mean = total / n
        sd = math.sqrt(max(0.0, sq / n - mean * mean))
        score = abs(val - mean) / sd if sd > 0.0 else 0.0
        if score > LIMIT:
            ids.append(rid)
            sensors.append(sensor)
            values.append(float(val))
            scores.append(math.floor(score * 100.0 + 0.5) / 100.0)

    out = pa.table({
        "reading_id": pa.array(ids, pa.string()),
        "sensor": pa.array(sensors, pa.string()),
        "value": pa.array(values, pa.float64()),
        "z_score": pa.array(scores, pa.float64()),
    })
    with ipc.new_stream(sys.stdout.buffer, out.schema) as writer:
        writer.write_table(out)


if __name__ == "__main__":
    main()
