# Supply Chain Data Pipeline - Medallion Architecture

A production-grade data engineering pipeline built with PySpark and Delta Lake, simulating a real-world supply chain data platform using a medallion architecture (Bronze, Silver, Gold layers).

## Architecture

```
Raw CSV (140,000 rows)
	↓
BRONZE LAYER    → Raw ingestion, Parquet storage, schema preservation
	↓
SILVER LAYER    → Deduplication, null handling, type casting, business columns
	↓
GOLD LAYER      → KPI aggregation by Region and Product
```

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

- **PySpark** — distributed data processing across all pipeline layers
- **Delta Lake** — medallion architecture pattern (Bronze / Silver / Gold)
- **PyArrow** — Parquet file format for intermediate storage
- **Python 3.12**

## Project Structure

```
supply_chain_pipeline/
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

This pipeline simulates a global manufacturing supply chain operating across 50+ regions with multiple product lines. It ingests raw factory inventory data, applies data quality rules across medallion layers, and produces aggregated KPIs ready for supply chain analytics and operational decision-making.
