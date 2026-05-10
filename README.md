markdown# Royal Canin Supply Chain Data Pipeline

A production-grade data engineering pipeline built with PySpark, simulating a real-world pet food supply chain data platform aligned with Mars/Royal Canin's data engineering stack.

## Architecture
Raw CSV (10M rows)
↓
BRONZE LAYER      → Raw ingestion, Parquet storage, no transformations
↓
SILVER LAYER      → Deduplication, NaN handling, type casting, business columns
↓
GOLD LAYER        → KPI aggregation by Region and Product

## Data Quality Results

| Metric | Bronze | Silver |
|---|---|---|
| Total Rows | 140,000 | 76,014 |
| Duplicate Rows | 51,120 (36.5%) | 0 (0%) |
| Missing Values | 0 | 0 |
| Negative Quantities | 5,505 (3.9%) | 0 (0%) |

## Gold Layer KPIs

Aggregated by Region and Product:
- Total Quantity
- Average Price
- Total Inventory Value
- Record Count

## Tech Stack

- **PySpark** — distributed data processing
- **Pandas** — Bronze layer ingestion
- **PyArrow** — Parquet file format
- **Delta Lake** — medallion architecture pattern
- **Python 3.14**

## Project Structure

```
royal_canin_pipeline/
├── data/
│   ├── factory_inventory.csv
│   └── generate_sample_data.py
├── src/
│   ├── main.py
│   ├── transformers.py
│   └── data_quality.py
├── output/
│   ├── bronze/
│   ├── silver/
│   └── gold/
├── requirements.txt
└── README.md
```

## How to Run

```bash
# Create and activate virtual environment
python -m venv .venv
.venv\Scripts\activate

# Install dependencies
pip install -r requirements.txt

# Generate dataset
python data/generate_sample_data.py

# Run pipeline
python src/main.py
```

## Business Context

Royal Canin operates a global supply chain across 50+ regions with multiple pet food product lines. This pipeline simulates ingesting raw factory inventory data, cleaning it, and producing business-ready KPIs for supply chain decision-making.
