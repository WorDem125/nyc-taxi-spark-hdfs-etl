from pyspark.sql import DataFrame

BASE_PATH = "hdfs://namenode:8020/data/taxi/processed"


def save_to_hdfs(trips_df: DataFrame, payments_df: DataFrame, time_df: DataFrame) -> None:
    """
    Записывает три DataFrame в HDFS в формате Parquet
    с партиционированием по year и month.
    """
    trips_df.write \
        .mode("overwrite") \
        .partitionBy("year", "month") \
        .parquet(f"{BASE_PATH}/trips")

    payments_df.write \
        .mode("overwrite") \
        .partitionBy("year", "month") \
        .parquet(f"{BASE_PATH}/payments")

    time_df.write \
        .mode("overwrite") \
        .partitionBy("year", "month") \
        .parquet(f"{BASE_PATH}/time")
