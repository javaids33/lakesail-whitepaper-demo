//! Flags sensor readings that sit more than `LIMIT` standard deviations from the sensor's mean.
//!
//! Contract with the runtime: each pinned input is an Arrow IPC stream at `/in/<alias>.arrow`,
//! and the result is written to stdout as an Arrow IPC stream. Nothing else is reachable.
use std::{collections::BTreeMap, error::Error, fs::File, io, sync::Arc};

use arrow_array::{cast::AsArray, types::Float64Type, ArrayRef, Float64Array, RecordBatch, StringArray};
use arrow_ipc::{reader::StreamReader, writer::StreamWriter};

const LIMIT: f64 = 2.0;

fn main() -> Result<(), Box<dyn Error>> {
    let mut rows: Vec<(String, String, f64)> = Vec::new();
    for batch in StreamReader::try_new(File::open("/in/readings.arrow")?, None)? {
        let batch = batch?;
        let col = |name: &str| batch.column_by_name(name).ok_or(format!("missing column {name}"));
        let (ids, sensors) = (col("reading_id")?.clone(), col("sensor")?.clone());
        let (ids, sensors) = (ids.as_string::<i64>(), sensors.as_string::<i64>());
        let values = col("value")?.as_primitive::<Float64Type>().clone();
        for i in 0..batch.num_rows() {
            rows.push((ids.value(i).into(), sensors.value(i).into(), values.value(i)));
        }
    }

    let mut stats: BTreeMap<&str, (f64, f64, f64)> = BTreeMap::new();
    for (_, sensor, v) in &rows {
        let s = stats.entry(sensor).or_default();
        *s = (s.0 + 1.0, s.1 + v, s.2 + v * v);
    }

    let (mut ids, mut sensors, mut values, mut scores) = (vec![], vec![], vec![], vec![]);
    for (id, sensor, v) in &rows {
        let (n, sum, sq) = stats[sensor.as_str()];
        let mean = sum / n;
        let sd = (sq / n - mean * mean).max(0.0).sqrt();
        let score = if sd > 0.0 { (v - mean).abs() / sd } else { 0.0 };
        if score > LIMIT {
            ids.push(id.as_str());
            sensors.push(sensor.as_str());
            values.push(*v);
            scores.push((score * 100.0).round() / 100.0);
        }
    }

    let out = RecordBatch::try_from_iter([
        ("reading_id", Arc::new(StringArray::from(ids)) as ArrayRef),
        ("sensor", Arc::new(StringArray::from(sensors)) as ArrayRef),
        ("value", Arc::new(Float64Array::from(values)) as ArrayRef),
        ("z_score", Arc::new(Float64Array::from(scores)) as ArrayRef),
    ])?;
    let mut writer = StreamWriter::try_new(io::stdout().lock(), &out.schema())?;
    writer.write(&out)?;
    writer.finish()?;
    Ok(())
}
