import sys
import os

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from pyspark.sql import SparkSession
from extract import read_raw_data
from transform import clean_data, normalize_data, split_categories
from load import save_to_hdfs


def create_spark_session() -> SparkSession:
    return (
        SparkSession.builder
        .appName("NYC Taxi HDFS ETL")
        .master("spark://spark-master:7077")
        .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:8020")
        .config("spark.sql.legacy.timeParserPolicy", "LEGACY")
        .config("spark.driver.host", "spark-master")
        .config("spark.driver.bindAddress", "0.0.0.0")
        .config("spark.network.timeout", "120s")
        .config("spark.executor.heartbeatInterval", "20s")
        .getOrCreate()
    )


def main() -> None:
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    print("читаем raw-данные из HDFS...")
    df = read_raw_data(spark)
    raw_count = df.count()
    print(f"загружено строк: {raw_count:,}")

    print("очистка данных...")
    df_clean = clean_data(df)
    clean_count = df_clean.count()
    print(f"после очистки: {clean_count:,}  (удалено: {raw_count - clean_count:,})")

    print("нормализация...")
    df_normalized = normalize_data(df_clean)

    trips_df, payments_df, time_df = split_categories(df_normalized)
    print(f"trips:    {trips_df.count():,}")
    print(f"payments: {payments_df.count():,}")
    print(f"time:     {time_df.count():,}")

    print("запись в HDFS (parquet, партиционирование по year/month)...")
    save_to_hdfs(trips_df, payments_df, time_df)
    print("готово")

    spark.stop()


if __name__ == "__main__":
    main()
