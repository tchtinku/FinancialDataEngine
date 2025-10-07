import os
from typing import Optional
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.types import StructType


def create_spark(app_name: str = "FinancialDataEngine") -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def read_dataset(spark: SparkSession, path: str, fmt: Optional[str] = None, schema: Optional[StructType] = None) -> DataFrame:
    if not fmt:
        ext = os.path.splitext(path)[1].lower()
        fmt = {".csv": "csv", ".json": "json", ".parquet": "parquet"}.get(ext, "csv")

    reader = spark.read
    if schema is not None:
        reader = reader.schema(schema)

    if fmt == "csv":
        return reader.option("header", True).option("inferSchema", schema is None).csv(path)
    if fmt == "json":
        return reader.option("inferSchema", schema is None).json(path)
    if fmt == "parquet":
        return reader.parquet(path)
    raise ValueError(f"Unsupported format: {fmt}")


def simulate_high_freq_data(spark: SparkSession, num_records: int = 2_000_000) -> DataFrame:
    from pyspark.sql import functions as F

    df = (
        spark.range(0, num_records)
        .withColumn("timestamp", (F.current_timestamp() - F.expr("INTERVAL 1 DAY")) + (F.col("id") * F.expr("INTERVAL 40 milliseconds")))
        .withColumn("symbol", F.when((F.col("id") % 5 == 0), F.lit("AAPL")).when((F.col("id") % 5 == 1), F.lit("MSFT")).when((F.col("id") % 5 == 2), F.lit("GOOG")).when((F.col("id") % 5 == 3), F.lit("AMZN")).otherwise(F.lit("META")))
        .withColumn("price", F.round(F.rand(seed=42) * 100 + 50, 2))
        .withColumn("quantity", (F.rand(seed=7) * 1000).cast("int"))
        .withColumn("side", F.when(F.rand(seed=99) > 0.5, F.lit("BUY")).otherwise(F.lit("SELL")))
    )
    return df
