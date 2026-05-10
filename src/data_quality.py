from pyspark.sql.functions import col


def run_data_quality_checks(df, layer_name):

    """
    Data Quality Layer:
    Run validation checks on Spark DataFrames.
    """

    print(f"\nDATA QUALITY REPORT - {layer_name}")
    print("-" * 50)

    # Total rows
    total_rows = df.count()

    # Duplicate rows
    duplicate_rows = total_rows - df.dropDuplicates().count()

    # Missing values
    missing_quantity = df.filter(
        col("Quantity").isNull()
    ).count()

    missing_price = df.filter(
        col("Price").isNull()
    ).count()

    # Invalid quantities
    negative_quantity = df.filter(
        col("Quantity") < 0
    ).count()

    # Percentages
    duplicate_pct = (
        round((duplicate_rows / total_rows) * 100, 2)
        if total_rows > 0 else 0
    )

    missing_quantity_pct = (
        round((missing_quantity / total_rows) * 100, 2)
        if total_rows > 0 else 0
    )

    missing_price_pct = (
        round((missing_price / total_rows) * 100, 2)
        if total_rows > 0 else 0
    )

    negative_quantity_pct = (
        round((negative_quantity / total_rows) * 100, 2)
        if total_rows > 0 else 0
    )

    # Print report
    print(f"Total Rows: {total_rows:,}")

    print(
        f"Duplicate Rows: {duplicate_rows:,} "
        f"({duplicate_pct}%)"
    )

    print(
        f"Missing Quantity: {missing_quantity:,} "
        f"({missing_quantity_pct}%)"
    )

    print(
        f"Missing Price: {missing_price:,} "
        f"({missing_price_pct}%)"
    )

    print(
        f"Negative Quantity Rows: {negative_quantity:,} "
        f"({negative_quantity_pct}%)"
    )

    print("-" * 50)