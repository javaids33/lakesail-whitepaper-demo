"""Runs inside Spark: plan a copy of each table to a new location with Iceberg's own procedure."""
import json
import sys

from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
plans = {}
for name, (source, target) in json.loads(sys.argv[1]).items():
    row = spark.sql(
        f"CALL lake.system.rewrite_table_path(table => '{name}', "
        f"source_prefix => '{source}', target_prefix => '{target}')").first()
    plans[name] = {"latest": row["latest_version"], "files": row["file_list_location"]}
print("RESULT " + json.dumps(plans))
