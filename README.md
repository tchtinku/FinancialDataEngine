# Financial Data Analysis Engine

Python + PySpark engine to ingest, validate, and analyze high-frequency financial datasets (2M+ records/day). Demonstrates data quality checks, rolling analytics, and basic visualization.

## Features
- Ingestion: CSV/JSON/Parquet; optional high-frequency data simulation
- Validation: missing values, duplicates, numeric range checks; z-score outlier detection
- Analysis: daily summaries, rolling average/volatility
- Visualization: price distribution, volume over time (sampled)

## Project Structure
```
FinancialDataEngine/
├── engine.py                 # CLI runner
├── src/
│   ├── ingestion.py          # Spark session, readers, simulator
│   ├── validation.py         # data quality checks
│   ├── analysis.py           # summaries, rolling metrics
│   └── visualization.py      # matplotlib/seaborn helpers
└── README.md
```

## Setup
- Python 3.9+
- Install dependencies (local):
```bash
pip install pyspark pandas numpy matplotlib seaborn
```

## Run
- Simulate 2M records and run pipeline with plots:
```bash
python FinancialDataEngine/engine.py --simulate --records 2000000 --plots --outdir outputs
```

- Read existing dataset:
```bash
python FinancialDataEngine/engine.py --input data/trades.parquet --format parquet --plots
```

Outputs are written to the `--outdir` directory (e.g., `daily_summary.parquet`, `price_distribution.png`).

## Resume Bullet
Financial Data Analysis Engine – Architected Python and PySpark framework to validate and analyze high-frequency data streams (2M+ records/day), detecting anomalies, computing rolling metrics, and generating dashboards for actionable insights.
