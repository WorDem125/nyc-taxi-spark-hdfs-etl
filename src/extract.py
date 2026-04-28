from pyspark.sql import SparkSession, DataFrame

HDFS_RAW_PATH = "hdfs://namenode:8020/data/taxi/raw"


def read_raw_data(spark: SparkSession, path: str = HDFS_RAW_PATH) -> DataFrame:
    return spark.read.parquet(path)
