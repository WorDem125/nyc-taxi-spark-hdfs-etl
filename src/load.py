"""
load.py — запись нормализованных данных в HDFS в формате Parquet.
"""

from pyspark.sql import DataFrame

HDFS_BASE = "hdfs://namenode:8020/data/taxi/processed"


def write_to_hdfs(df: DataFrame, path: str, partition_cols: list = None) -> None:
    """Записывает DataFrame в HDFS (Parquet, overwrite)."""
    writer = df.write.mode("overwrite").format("parquet")
    if partition_cols:
        writer = writer.partitionBy(*partition_cols)
    writer.save(path)
    print(f"[load] Записано → {path}")


def save_trips(df: DataFrame) -> None:
    write_to_hdfs(df, f"{HDFS_BASE}/trips", partition_cols=["year", "month"])


def save_payments(df: DataFrame) -> None:
    write_to_hdfs(df, f"{HDFS_BASE}/payments", partition_cols=["year", "month"])


def save_time(df: DataFrame) -> None:
    write_to_hdfs(df, f"{HDFS_BASE}/time", partition_cols=["year", "month"])
