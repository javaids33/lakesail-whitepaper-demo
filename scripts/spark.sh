#!/bin/sh
# Run a PySpark script on Spark 4.1 + Iceberg 1.12 against the demo catalog.
set -eu
cd "$(dirname "$0")/.."
BASE=https://repo1.maven.org/maven2/org/apache/iceberg
mkdir -p .cache/jars
for jar in iceberg-spark-runtime-4.1_2.13 iceberg-aws-bundle; do
  [ -f ".cache/jars/$jar-1.12.0.jar" ] || curl -sfo ".cache/jars/$jar-1.12.0.jar" "$BASE/$jar/1.12.0/$jar-1.12.0.jar"
done
script=$(basename "$1"); shift
exec docker run --rm --network exectable_default --memory 2500m \
  -v "$PWD/deploy:/deploy:ro" -v "$PWD/.cache/jars:/jars:ro" \
  -e AWS_ACCESS_KEY_ID=admin -e AWS_SECRET_ACCESS_KEY=password -e AWS_REGION=us-east-1 \
  apache/spark:4.1.1-scala2.13-java17-python3-ubuntu /opt/spark/bin/spark-submit \
  --master 'local[2]' --driver-memory 1g \
  --conf 'spark.driver.extraClassPath=/jars/*' \
  --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
  --conf spark.sql.catalog.lake=org.apache.iceberg.spark.SparkCatalog \
  --conf spark.sql.catalog.lake.type=rest \
  --conf spark.sql.catalog.lake.uri=http://iceberg-rest:8181 \
  --conf spark.sql.catalog.lake.io-impl=org.apache.iceberg.aws.s3.S3FileIO \
  --conf spark.sql.catalog.lake.s3.endpoint=http://minio:9000 \
  --conf spark.sql.catalog.lake.s3.path-style-access=true \
  "/deploy/$script" "$@"
