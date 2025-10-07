from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def daily_summary(df: DataFrame) -> DataFrame:
    return (
        df.withColumn("date", F.to_date("timestamp"))
        .groupBy("date", "symbol")
        .agg(
            F.count("*").alias("num_trades"),
            F.avg("price").alias("avg_price"),
            F.stddev("price").alias("volatility"),
            F.sum("quantity").alias("volume"),
        )
        .orderBy("date", "symbol")
    )


def rolling_metrics(df: DataFrame, partition_cols=("symbol",), order_col: str = "timestamp", window_size: int = 1000) -> DataFrame:
    w = Window.partitionBy(*partition_cols).orderBy(order_col).rowsBetween(-window_size, 0)
    return df.select(
        "timestamp",
        "symbol",
        "price",
        F.avg("price").over(w).alias("rolling_avg_price"),
        F.stddev("price").over(w).alias("rolling_volatility"),
    )
