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
        .appName("NYC Taxi HDFS ETL Pipeline")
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
    print("=" * 55)
    print("  NYC Taxi HDFS ETL Pipeline — старт")
    print("=" * 55)

    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    # Extract
    print("\n[1/4] Чтение raw-данных из HDFS...")
    df = read_raw_data(spark)
    raw_count = df.count()
    print(f"      Строк загружено: {raw_count:,}")

    # Clean
    print("\n[2/4] Очистка данных...")
    df_clean = clean_data(df)
    clean_count = df_clean.count()
    removed = raw_count - clean_count
    print(f"      Строк после очистки: {clean_count:,}  (удалено: {removed:,})")

    # Normalize
    print("\n[3/4] Нормализация...")
    df_normalized = normalize_data(df_clean)
    print("      Нормализация выполнена успешно")

    # Split
    trips_df, payments_df, time_df = split_categories(df_normalized)
    print(f"      trips:    {trips_df.count():,} строк")
    print(f"      payments: {payments_df.count():,} строк")
    print(f"      time:     {time_df.count():,} строк")

    # Load
    print("\n[4/4] Запись в HDFS (Parquet, partitionBy year/month)...")
    save_to_hdfs(trips_df, payments_df, time_df)
    print("      Данные успешно записаны в HDFS:")
    print("        hdfs://namenode:8020/data/taxi/processed/trips")
    print("        hdfs://namenode:8020/data/taxi/processed/payments")
    print("        hdfs://namenode:8020/data/taxi/processed/time")

    print("\n" + "=" * 55)
    print("  Пайплайн завершён успешно!")
    print("=" * 55)

    spark.stop()


if __name__ == "__main__":
    main()
