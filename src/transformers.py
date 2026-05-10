from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col, initcap, upper, round,
    avg, sum, count, when, to_date, isnan
)

def clean_inventory_data(df: DataFrame) -> DataFrame:
    """
    Silver Layer:
    Clean and standardize raw bronze data.
    """
    # Remove duplicates
    df = df.dropDuplicates()

    # Standardize region and product naming
    df = (
        df.withColumn("Region", initcap(col("Region")))
          .withColumn("Product", upper(col("Product")))
    )

    # Handle NaN before casting
    df = df.withColumn("Quantity",
        when(isnan(col("Quantity")), None)
        .otherwise(col("Quantity"))
        .cast("integer")
    )
    df = df.withColumn("Price",
        when(isnan(col("Price")), None)
        .otherwise(col("Price"))
        .cast("double")
    )
    df = df.withColumn("Date", to_date(col("Date")))

    # Remove invalid rows
    df = df.filter(col("Quantity").isNotNull())
    df = df.filter(col("Price").isNotNull())
    df = df.filter(col("Quantity") >= 0)

    # Add business columns
    df = df.withColumn(
        "Inventory_Value",
        round(col("Quantity") * col("Price"), 2)
    )
    df = df.withColumn(
        "Low_Stock",
        when(col("Quantity") < 500, True).otherwise(False)
    )

    return df


def create_gold_kpis(df: DataFrame) -> DataFrame:
    """
    Gold Layer:
    Aggregate cleaned silver data into business KPIs.
    """
    gold_df = (
        df.groupBy("Region", "Product")
          .agg(
              sum("Quantity").alias("Total_Quantity"),
              round(avg("Price"), 2).alias("Average_Price"),
              round(sum("Inventory_Value"), 2).alias("Total_Inventory_Value"),
              count("*").alias("Record_Count")
          )
    )
    return gold_df
