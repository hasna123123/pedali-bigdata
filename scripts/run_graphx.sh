#!/bin/bash
# Equivalent macOS / Linux de run_graphx.ps1.
# Prerequis : notebook 06 execute (exports Parquet) et aucun autre kernel Spark actif.
# Usage :  bash scripts/run_graphx.sh
set -e
docker cp "$(dirname "$0")/../graphx/graphx_analysis.scala" jupyter:/tmp/graphx_analysis.scala
docker exec -i jupyter /usr/local/spark/bin/spark-shell \
  --master spark://spark-master:7077 \
  --conf spark.driver.host=jupyter \
  --conf spark.driver.bindAddress=0.0.0.0 \
  --conf spark.executor.memory=1g \
  --conf spark.cores.max=4 \
  --conf spark.sql.session.timeZone=UTC \
  --packages org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 \
  --conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 \
  --conf spark.hadoop.fs.s3a.access.key=minioadmin \
  --conf spark.hadoop.fs.s3a.secret.key=minioadmin \
  --conf spark.hadoop.fs.s3a.path.style.access=true \
  --conf spark.hadoop.fs.s3a.connection.ssl.enabled=false \
  --conf spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem \
  -i /tmp/graphx_analysis.scala </dev/null
