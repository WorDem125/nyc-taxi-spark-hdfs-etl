#!/usr/bin/env bash
# ─────────────────────────────────────────────────────────────────────────────
# run_pipeline.sh — запуск ETL-пайплайна через spark-submit
#
# Запуск:
#   docker exec spark-master bash /scripts/run_pipeline.sh
# ─────────────────────────────────────────────────────────────────────────────

set -euo pipefail

SPARK_MASTER="${SPARK_MASTER:-spark://spark-master:7077}"
HDFS_DEFAULT="${HDFS_DEFAULT:-hdfs://namenode:8020}"
PIPELINE_PATH="${PIPELINE_PATH:-/work/src/pipeline.py}"
SPARK_SUBMIT="/usr/local/spark/bin/spark-submit"
PYTHON="/opt/conda/bin/python3"

echo "========================================"
echo " NYC Taxi ETL — spark-submit"
echo " Master : $SPARK_MASTER"
echo " HDFS   : $HDFS_DEFAULT"
echo " Script : $PIPELINE_PATH"
echo "========================================"

PYSPARK_PYTHON="$PYTHON" PYSPARK_DRIVER_PYTHON="$PYTHON" \
"$SPARK_SUBMIT" \
    --master "$SPARK_MASTER" \
    --name "NYC Taxi HDFS ETL Pipeline" \
    --conf "spark.hadoop.fs.defaultFS=${HDFS_DEFAULT}" \
    --conf "spark.executor.memory=2g" \
    --conf "spark.driver.memory=1g" \
    --conf "spark.driver.host=spark-master" \
    --conf "spark.sql.legacy.timeParserPolicy=LEGACY" \
    --conf "spark.pyspark.python=${PYTHON}" \
    --conf "spark.pyspark.driver.python=${PYTHON}" \
    --conf "spark.network.timeout=120s" \
    --conf "spark.executor.heartbeatInterval=20s" \
    "$PIPELINE_PATH"

echo ""
echo "Пайплайн завершён. Результаты:"
echo "  hdfs dfs -ls ${HDFS_DEFAULT}/data/taxi/processed"
