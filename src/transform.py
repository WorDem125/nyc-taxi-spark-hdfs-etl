"""
transform.py — нормализация и разделение данных NYC Yellow Taxi.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import TimestampType, IntegerType, DoubleType


def cast_columns(df: DataFrame) -> DataFrame:
    """Приводит колонки к корректным типам данных."""
    return (
        df
        .withColumn("tpep_pickup_datetime",  F.col("tpep_pickup_datetime").cast(TimestampType()))
        .withColumn("tpep_dropoff_datetime", F.col("tpep_dropoff_datetime").cast(TimestampType()))
        .withColumn("passenger_count",       F.col("passenger_count").cast(IntegerType()))
        .withColumn("trip_distance",         F.col("trip_distance").cast(DoubleType()))
        .withColumn("fare_amount",           F.col("fare_amount").cast(DoubleType()))
        .withColumn("tip_amount",            F.col("tip_amount").cast(DoubleType()))
        .withColumn("total_amount",          F.col("total_amount").cast(DoubleType()))
    )


def clean_data(df: DataFrame) -> DataFrame:
    """Удаляет null-даты и строки с физически невозможными значениями."""
    return df.filter(
        F.col("tpep_pickup_datetime").isNotNull()
        & F.col("tpep_dropoff_datetime").isNotNull()
        & (F.col("trip_distance")   > 0)
        & (F.col("passenger_count") > 0)
        & (F.col("total_amount")    > 0)
    )


def add_time_columns(df: DataFrame) -> DataFrame:
    """Добавляет year, month, day, hour из tpep_pickup_datetime."""
    return (
        df
        .withColumn("year",  F.year("tpep_pickup_datetime"))
        .withColumn("month", F.month("tpep_pickup_datetime"))
        .withColumn("day",   F.dayofmonth("tpep_pickup_datetime"))
        .withColumn("hour",  F.hour("tpep_pickup_datetime"))
    )


def normalize(df: DataFrame) -> DataFrame:
    """Полный пайплайн: cast → clean → add_time_columns."""
    df = cast_columns(df)
    df = clean_data(df)
    df = add_time_columns(df)
    return df


def split_into_categories(df: DataFrame):
    """
    Разделяет DataFrame на три логических домена.
    Returns: (trips_df, payments_df, time_df)
    """
    trips_df = df.select(
        "tpep_pickup_datetime", "tpep_dropoff_datetime",
        "passenger_count", "trip_distance",
        "PULocationID", "DOLocationID", "year", "month",
    )
    payments_df = df.select(
        "tpep_pickup_datetime", "payment_type",
        "fare_amount", "tip_amount", "total_amount", "year", "month",
    )
    time_df = df.select(
        "tpep_pickup_datetime", "year", "month", "day", "hour",
    )
    return trips_df, payments_df, time_df
