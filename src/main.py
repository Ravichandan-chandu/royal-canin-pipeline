import os
import sys
import time
import glob as glob_lib
import pandas as pd
import os
import sys
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import SparkSession

from transformers import (
    clean_inventory_data,
    create_gold_kpis
)

from data_quality import run_data_quality_checks


# -----------------------------
# PATHS
# -----------------------------

RAW_FILE = "data/factory_inventory.csv"

BRONZE_PATH = "output/bronze"
SILVER_PATH = "output/silver"
GOLD_PATH = "output/gold"

CHUNK_SIZE = 500_000


# -----------------------------
# CREATE SPARK SESSION
# -----------------------------

def create_spark():

    spark = (
        SparkSession.builder
        .appName("RoyalCaninPipeline")
        .master("local[*]")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.ui.enabled", "false")
        .config("spark.pyspark.python", sys.executable)
        .config("spark.pyspark.driver.python", sys.executable)
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    return spark


# -----------------------------
# CREATE OUTPUT FOLDERS
# -----------------------------

def create_folders():

    os.makedirs(BRONZE_PATH, exist_ok=True)
    os.makedirs(SILVER_PATH, exist_ok=True)
    os.makedirs(GOLD_PATH, exist_ok=True)


# -----------------------------
# BRONZE INGESTION
# -----------------------------

def ingest_bronze(input_path: str, output_path: str):

    """
    Bronze Layer:
    Read raw CSV in chunks and save as parquet.
    Raw data preserved without transformations.
    """

    start = time.time()

    part = 0
    total_rows = 0

    for chunk in pd.read_csv(input_path, chunksize=CHUNK_SIZE):

        out_file = os.path.join(
            output_path,
            f"part_{part:04d}.parquet"
        )

        chunk.to_parquet(
            out_file,
            index=False,
            compression="snappy"
        )

        rows = len(chunk)

        total_rows += rows

        print(f"Bronze: saved part_{part:04d} — {rows:,} rows")

        part += 1

    end = time.time()

    print("\nBronze ingestion complete")
    print(f"Files written: {part}")
    print(f"Total rows processed: {total_rows:,}")
    print(f"Execution time: {round(end-start,2)} seconds")


# -----------------------------
# HELPERS: bypass Hadoop NativeIO
# Use pandas for all parquet I/O so
# Spark never touches the Windows filesystem
# -----------------------------

def read_parquet_dir(spark, path):
    files = sorted(glob_lib.glob(os.path.join(path, "*.parquet")))
    pandas_df = pd.concat(
        [pd.read_parquet(f) for f in files],
        ignore_index=True
    )
    return spark.createDataFrame(pandas_df)


def write_parquet(spark_df, path, filename):
    out_file = os.path.join(path, filename)
    spark_df.toPandas().to_parquet(
        out_file,
        index=False,
        compression="snappy"
    )


# -----------------------------
# MAIN PIPELINE
# -----------------------------

def main():

    pipeline_start = time.time()

    create_folders()

    spark = create_spark()

    # -----------------------------------
    # BRONZE LAYER
    # -----------------------------------

    print("\nStarting Bronze Layer...")

    ingest_bronze(
        input_path=RAW_FILE,
        output_path=BRONZE_PATH
    )

    bronze_df = read_parquet_dir(spark, BRONZE_PATH)

    print(f"\nBronze rows: {bronze_df.count():,}")

    run_data_quality_checks(bronze_df, "Bronze")

    # -----------------------------------
    # SILVER LAYER
    # -----------------------------------

    print("\nStarting Silver Layer...")

    silver_df = clean_inventory_data(bronze_df)

    write_parquet(silver_df, SILVER_PATH, "silver.parquet")

    print(f"Silver rows: {silver_df.count():,}")

    run_data_quality_checks(silver_df, "Silver")

    # -----------------------------------
    # GOLD LAYER
    # -----------------------------------

    print("\nStarting Gold Layer...")

    gold_df = create_gold_kpis(silver_df)

    write_parquet(gold_df, GOLD_PATH, "gold.parquet")

    print("\nSample Gold KPIs:")

    gold_df.show(10, truncate=False)

    # -----------------------------------
    # PIPELINE END
    # -----------------------------------

    pipeline_end = time.time()

    print(
        f"\nPipeline completed successfully "
        f"in {round(pipeline_end - pipeline_start,2)} seconds"
    )

    spark.stop()
    


# -----------------------------
# ENTRY POINT
# -----------------------------

if __name__ == "__main__":
    main()
