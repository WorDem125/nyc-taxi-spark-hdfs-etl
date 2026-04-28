from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, DoubleType


def clean_data(df: DataFrame) -> DataFrame:
    # фильтруем записи с нулевым расстоянием, без суммы и за пределами 2019-2021
    return df.filter(
        (F.col("trip_distance") > 0)
        & F.col("fare_amount").isNotNull()
        & F.col("tpep_pickup_datetime").isNotNull()
        & (F.year(F.col("tpep_pickup_datetime")) >= 2019)
        & (F.year(F.col("tpep_pickup_datetime")) <= 2021)
    )


def normalize_data(df: DataFrame) -> DataFrame:
    # приводим типы и добавляем временные поля
    return (
        df
        .withColumn("passenger_count", F.col("passenger_count").cast(IntegerType()))
        .withColumn("RatecodeID",       F.col("RatecodeID").cast(IntegerType()))
        .withColumn("trip_distance",    F.col("trip_distance").cast(DoubleType()))
        .withColumn("fare_amount",      F.col("fare_amount").cast(DoubleType()))
        .withColumn("tip_amount",       F.col("tip_amount").cast(DoubleType()))
        .withColumn("total_amount",     F.col("total_amount").cast(DoubleType()))
        .withColumn("year",             F.year(F.col("tpep_pickup_datetime")))
        .withColumn("month",            F.month(F.col("tpep_pickup_datetime")))
        .withColumn("day",              F.dayofmonth(F.col("tpep_pickup_datetime")))
        .withColumn("hour",             F.hour(F.col("tpep_pickup_datetime")))
        .withColumn("trip_id",          F.monotonically_increasing_id())
    )


def split_categories(df: DataFrame):
    # разбиваем на три таблицы: маршруты, платежи, время
    trips_df = df.select(
        "trip_id", "tpep_pickup_datetime", "VendorID",
        "passenger_count", "trip_distance",
        "PULocationID", "DOLocationID",
        "year", "month",
    )

    payments_df = df.select(
        "trip_id", "tpep_pickup_datetime",
        "payment_type", "fare_amount", "tip_amount", "total_amount",
        "year", "month",
    )

    time_df = df.select(
        "trip_id", "tpep_pickup_datetime",
        "year", "month", "day", "hour",
    )

    return trips_df, payments_df, time_df
