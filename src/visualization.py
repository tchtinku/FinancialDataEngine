from typing import Optional
import os
import matplotlib
# Set backend before importing pyplot to avoid GUI/PIL issues
matplotlib.use("Agg", force=True)
import matplotlib.pyplot as plt
import seaborn as sns
from pyspark.sql import DataFrame


def plot_price_distribution(df: DataFrame, out_path: Optional[str] = None, sample: int = 100000) -> None:
    pdf = df.select("price").sample(fraction=min(1.0, sample / df.count())).toPandas()
    sns.histplot(pdf["price"], kde=True)
    plt.title("Price Distribution")
    plt.tight_layout()
    if out_path:
        plt.savefig(out_path, dpi=200)
    plt.close()


def plot_volume_over_time(df: DataFrame, out_path: Optional[str] = None, sample: int = 100000) -> None:
    pdf = df.select("timestamp", "quantity").orderBy("timestamp").sample(fraction=min(1.0, sample / df.count())).toPandas()
    pdf = pdf.sort_values("timestamp")
    plt.figure(figsize=(10, 4))
    plt.plot(pdf["timestamp"], pdf["quantity"], alpha=0.6)
    plt.title("Trade Quantity Over Time (sampled)")
    plt.xlabel("Time")
    plt.ylabel("Quantity")
    plt.tight_layout()
    if out_path:
        plt.savefig(out_path, dpi=200)
    plt.close()
