"""Runs inside the Spark container. Takes {operation: {mode: table}}, prints errors by table."""
import json
import sys
import time

from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
jvm = spark._jvm


def remove_orphans(name):
    # The SQL procedure refuses cutoffs under 24 hours; the action API does not.
    table = jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, name)
    action = jvm.org.apache.iceberg.spark.actions.SparkActions.get().deleteOrphanFiles(table)
    action.usePrefixListing(True).olderThan(int(time.time() * 1000) + 60_000).execute()


OPS = {
    "read": lambda t: spark.sql(f"SELECT * FROM {t}").collect(),
    "compute_table_stats": lambda t: spark.sql(f"CALL lake.system.compute_table_stats('{t}')").collect(),
    "rewrite_data_files": lambda t: spark.sql(
        f"CALL lake.system.rewrite_data_files(table => '{t}', options => map('rewrite-all','true'))").collect(),
    "expire_snapshots": lambda t: spark.sql(
        f"CALL lake.system.expire_snapshots(table => '{t}', retain_last => 1)").collect(),
    "remove_orphan_files": remove_orphans,
}
errors = {}
for op, modes in json.loads(sys.argv[1]).items():
    for name in modes.values():
        try:
            OPS[op](f"lake.interop.{name}")
            errors[name] = None
        except Exception as exc:
            errors[name] = str(exc).strip().splitlines()[0][:200]
print("RESULT " + json.dumps(errors))
