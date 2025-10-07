import argparse
import os
from pyspark.sql import DataFrame
from src.ingestion import create_spark, read_dataset, simulate_high_freq_data
from src.validation import check_missing, check_duplicates, check_numeric_ranges, add_zscore, count_outliers_by_z
from src.analysis import daily_summary, rolling_metrics

# Import visualization only when needed to avoid matplotlib import issues
def import_visualization():
    from src.visualization import plot_price_distribution, plot_volume_over_time
    return plot_price_distribution, plot_volume_over_time


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Financial Data Analysis Engine")
    p.add_argument("--input", type=str, default="", help="Path to input dataset (CSV/JSON/Parquet). If empty, simulate")
    p.add_argument("--format", type=str, default="", help="Input format override: csv/json/parquet")
    p.add_argument("--simulate", action="store_true", help="Simulate high-frequency dataset if no input provided")
    p.add_argument("--records", type=int, default=2_000_000, help="Number of records to simulate")
    p.add_argument("--outdir", type=str, default="outputs", help="Directory to write outputs/plots")
    p.add_argument("--plots", action="store_true", help="Generate basic plots")
    return p.parse_args()


def ensure_dir(path: str) -> None:
    os.makedirs(path, exist_ok=True)


def run_pipeline(args: argparse.Namespace) -> None:
    spark = create_spark("FinancialDataEngine")

    if args.input:
        df = read_dataset(spark, args.input, fmt=args.format or None)
    else:
        df = simulate_high_freq_data(spark, num_records=args.records)

    # Basic validations
    missing = check_missing(df, ["timestamp", "symbol", "price", "quantity"])
    dups = check_duplicates(df, ["timestamp", "symbol", "price", "quantity", "side"])  # naive subset
    range_viol = check_numeric_ranges(df, "price", 0.0, 10_000.0)

    print("Missing counts:", missing)
    print("Duplicate rows:", dups)
    print("Price out-of-range count:", range_viol)

    # Outliers on price via z-score
    df_z = add_zscore(df, "price", "price_z")
    outliers = count_outliers_by_z(df_z, "price_z", threshold=3.0)
    print("Price outliers (|z|>3):", outliers)

    # Summaries
    daily = daily_summary(df)
    print("Daily summary sample:")
    for row in daily.limit(10).collect():
        print(row)

    roll = rolling_metrics(df)
    print("Rolling metrics sample:")
    for row in roll.limit(10).collect():
        print(row)

    # Outputs
    ensure_dir(args.outdir)
    daily.write.mode("overwrite").parquet(os.path.join(args.outdir, "daily_summary.parquet"))

    if args.plots:
        try:
            plot_price_distribution, plot_volume_over_time = import_visualization()
            plot_price_distribution(df, out_path=os.path.join(args.outdir, "price_distribution.png"))
            plot_volume_over_time(df, out_path=os.path.join(args.outdir, "volume_over_time.png"))
            print("Plots generated successfully")
        except ImportError as e:
            print(f"Could not generate plots due to import error: {e}")
            print("Continuing without plots...")

    spark.stop()


if __name__ == "__main__":
    run_pipeline(parse_args())
