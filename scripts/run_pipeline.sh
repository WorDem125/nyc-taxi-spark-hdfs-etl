#!/usr/bin/env bash
# ─────────────────────────────────────────────────────────────────────────────
# run_pipeline.sh — запуск ETL-пайплайна через spark-submit
#
# Запуск из контейнера spark-master:
#   docker exec spark-master bash /scripts/run_pipeline.sh
#
# Или с хост-машины:
#   docker exec spark-master \
#     spark-submit \
#       --master spark://spark-master:7077 \
#       --conf spark.hadoop.fs.defaultFS=hdfs://namenode:8020 \
#       /work/src/pipeline.py
# ─────────────────────────────────────────────────────────────────────────────

set -euo pipefail

SPARK_MASTER="${SPARK_MASTER:-spark://spark-master:7077}"
HDFS_DEFAULT="${HDFS_DEFAULT:-hdfs://namenode:8020}"
PIPELINE_PATH="${PIPELINE_PATH:-/work/src/pipeline.py}"

echo "========================================"
echo " NYC Taxi ETL — spark-submit"
echo " Master : $SPARK_MASTER"
echo " HDFS   : $HDFS_DEFAULT"
echo " Script : $PIPELINE_PATH"
echo "========================================"

spark-submit \
    --master "$SPARK_MASTER" \
    --name "NYC Taxi ETL Pipeline" \
    --conf "spark.hadoop.fs.defaultFS=${HDFS_DEFAULT}" \
    --conf "spark.executor.memory=2g" \
    --conf "spark.driver.memory=1g" \
    --conf "spark.sql.legacy.timeParserPolicy=LEGACY" \
    "$PIPELINE_PATH"

echo ""
echo "Пайплайн завершён. Результаты в HDFS:"
echo "  hdfs dfs -ls ${HDFS_DEFAULT}/data/taxi/processed"
