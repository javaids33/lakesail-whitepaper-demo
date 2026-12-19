//! Summarises anomalies per sensor. See anomaly_detector for the runtime contract.
use std::{collections::BTreeMap, error::Error, fs::File, io, sync::Arc};

use arrow_array::{cast::AsArray, types::Float64Type, ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray};
use arrow_ipc::{reader::StreamReader, writer::StreamWriter};

fn main() -> Result<(), Box<dyn Error>> {
    let mut summary: BTreeMap<String, (i64, f64)> = BTreeMap::new();
    for batch in StreamReader::try_new(File::open("/in/anomalies.arrow")?, None)? {
        let batch = batch?;
        let col = |name: &str| batch.column_by_name(name).ok_or(format!("missing column {name}"));
        let (sensors, scores) = (col("sensor")?.clone(), col("z_score")?.clone());
        let (sensors, scores) = (sensors.as_string::<i64>(), scores.as_primitive::<Float64Type>());
        for i in 0..batch.num_rows() {
            let s = summary.entry(sensors.value(i).into()).or_default();
            *s = (s.0 + 1, s.1.max(scores.value(i)));
        }
    }
    let out = RecordBatch::try_from_iter([
        ("sensor", Arc::new(StringArray::from_iter_values(summary.keys())) as ArrayRef),
        ("anomalies", Arc::new(Int64Array::from_iter_values(summary.values().map(|s| s.0))) as ArrayRef),
        ("worst_z_score", Arc::new(Float64Array::from_iter_values(summary.values().map(|s| s.1))) as ArrayRef),
    ])?;
    let mut writer = StreamWriter::try_new(io::stdout().lock(), &out.schema())?;
    writer.write(&out)?;
    writer.finish()?;
    Ok(())
}
