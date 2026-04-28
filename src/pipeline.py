"""
pipeline.py — точка входа ETL-пайплайна NYC Yellow Taxi.

Запуск через spark-submit из контейнера spark-master:
  docker exec spark-master bash /scripts/run_pipeline.sh
"""

import sys
import os

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from pyspark.sql import SparkSession
from extract import read_raw_data
from transform import normalize, split_into_categories
from load import save_trips, save_payments, save_time

HDFS_RAW_PATH = "hdfs://namenode:8020/data/taxi/raw"


def create_spark_session() -> SparkSession:
    return (
        SparkSession.builder
        .appName("NYC Taxi ETL Pipeline")
        .master("spark://spark-master:7077")
        .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:8020")
        .config("spark.driver.host", "spark-master")
        .config("spark.driver.bindAddress", "0.0.0.0")
        .config("spark.sql.legacy.timeParserPolicy", "LEGACY")
        .config("spark.executor.memory", "1g")
        .config("spark.driver.memory", "1g")
        .getOrCreate()
    )


def sep(title=""):
    line = "=" * 60
    print(f"\n{line}\n  {title}\n{line}" if title else line)


def main():
    sep("NYC Taxi ETL Pipeline — Start")
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    # Extract
    sep("EXTRACT")
    raw_df = read_raw_data(spark, HDFS_RAW_PATH)
    raw_count = raw_df.count()
    print(f"Сырых записей: {raw_count:,}")
    raw_df.printSchema()

    # Transform
    sep("TRANSFORM")
    clean_df = normalize(raw_df)
    clean_count = clean_df.count()
    removed = raw_count - clean_count
    print(f"Чистых записей : {clean_count:,}")
    print(f"Отфильтровано  : {removed:,} ({removed/raw_count*100:.1f}%)")

    trips_df, payments_df, time_df = split_into_categories(clean_df)

    # Load
    sep("LOAD")
    save_trips(trips_df)
    save_payments(payments_df)
    save_time(time_df)

    sep("ETL завершён успешно!")
    spark.stop()


if __name__ == "__main__":
    main()
