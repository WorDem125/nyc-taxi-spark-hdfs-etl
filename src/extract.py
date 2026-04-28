from pyspark.sql import SparkSession, DataFrame

HDFS_RAW_PATH = "hdfs://namenode:8020/data/taxi/raw"


def read_raw_data(spark: SparkSession, path: str = HDFS_RAW_PATH) -> DataFrame:
    """Читает сырые данные NYC Yellow Taxi из HDFS в формате Parquet."""
    df = spark.read.parquet(path)
    return df
