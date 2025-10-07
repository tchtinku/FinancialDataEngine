from typing import List, Tuple
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def check_missing(df: DataFrame, cols: List[str]) -> List[Tuple[str, int]]:
    results = []
    for c in cols:
        cnt = df.filter(F.col(c).isNull()).count()
        results.append((c, cnt))
    return results


def check_duplicates(df: DataFrame, subset: List[str]) -> int:
    return df.groupBy(*subset).count().filter(F.col("count") > 1).count()


def check_numeric_ranges(df: DataFrame, col: str, min_value: float, max_value: float) -> int:
    return df.filter((F.col(col) < min_value) | (F.col(col) > max_value)).count()


def add_zscore(df: DataFrame, col: str, z_col: str = "zscore") -> DataFrame:
    stats = df.select(F.mean(col).alias("mean"), F.stddev(col).alias("std")).collect()[0]
    mean, std = float(stats["mean"]), float(stats["std"]) if stats["std"] is not None else 0.0
    if std == 0.0:
        return df.withColumn(z_col, F.lit(0.0))
    return df.withColumn(z_col, (F.col(col) - mean) / std)


def count_outliers_by_z(df: DataFrame, z_col: str = "zscore", threshold: float = 3.0) -> int:
    return df.filter(F.abs(F.col(z_col)) > threshold).count()
