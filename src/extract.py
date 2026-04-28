"""
extract.py — чтение сырых данных NYC Yellow Taxi из HDFS.
"""

from pyspark.sql import SparkSession, DataFrame


def read_raw_data(spark: SparkSession, hdfs_path: str) -> DataFrame:
    """Читает данные из HDFS. Сначала пробует Parquet, при неудаче — CSV."""
    print(f"[extract] Чтение из: {hdfs_path}")
    try:
        df = spark.read.parquet(hdfs_path)
        fmt = "Parquet"
    except Exception:
        df = spark.read.option("header", "true").option("inferSchema", "true").csv(hdfs_path)
        fmt = "CSV"
    print(f"[extract] Формат: {fmt} | Записей: {df.count():,}")
    return df


def read_sample(spark: SparkSession, local_path: str) -> DataFrame:
    """Читает локальный CSV-файл для тестирования без HDFS."""
    print(f"[extract] Sample: {local_path}")
    df = spark.read.option("header", "true").option("inferSchema", "true").csv(local_path)
    print(f"[extract] Записей: {df.count():,}")
    return df
