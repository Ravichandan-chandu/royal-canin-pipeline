import pandas as pd
import random as rnd
import os

# GIVING THE PATH TO THE DATA FOLDER
OUTPUT_FILE = "data/factory_inventory.csv"

# Number of rows to generate
NUM_ROWS = 100_000

# Number of factory regions
NUM_REGIONS = 50

# List of pet food products
PRODUCTS = ['Cat_Food', 'Dog_Food', 'Pigeon_Food', 'Fish_Food', 'Bird_Food', 'Turtle_Food']

# Percentage of rows with missing values
MISSING_VALUE_RATE = 0.2

# Percentage of duplicate rows
DUPLICATE_RATE = 0.4

# Percentage of rows with negative quantities
NEGATIVE_RATE = 0.05

# Percentage of rows with typos in region names
TYPO_RATE = 0.05

# How many rows to process at a time (keeps memory low)
CHUNK_SIZE = 100_000

# Section 3: Create function to generate one fake row
def create_sample_data():
    region = "Region_" + str(rnd.randint(0, 49))
    product = rnd.choice(PRODUCTS)
    quantity = rnd.randint(100, 5000)
    price = rnd.uniform(3.0, 10.0)
    date = f"2026-04-{rnd.randint(1, 30):02d}"

    row = {
        "Region": region,
        "Product": product,
        "Quantity": quantity,
        "Price": price,
        "Date": date
    }
    return row

# Section 4: Apply data quality problems to a single row
def add_problems(row):
    # Problem 1: Missing values
    if rnd.random() < MISSING_VALUE_RATE:
        row['Quantity'] = None
        row['Price'] = None

    # Problem 2: Negative quantities
    if rnd.random() < NEGATIVE_RATE:
        if row['Quantity'] is not None:
            row['Quantity'] = -row['Quantity']

    # Problem 3: Typos in region names
    if rnd.random() < TYPO_RATE:
        row['Region'] = row['Region'].upper()

    return row

# Section 5: Generate and write data in chunks
os.makedirs(os.path.dirname(OUTPUT_FILE), exist_ok=True)

rows_written = 0
first_chunk = True

with open(OUTPUT_FILE, 'w', newline='') as f:
    while rows_written < NUM_ROWS:
        # How many rows to generate in this chunk
        batch_size = min(CHUNK_SIZE, NUM_ROWS - rows_written)

        # Generate clean rows
        chunk = [create_sample_data() for _ in range(batch_size)]

        # Add data quality problems
        chunk = [add_problems(row) for row in chunk]

        # Add duplicates proportional to chunk size
        num_duplicates = int(batch_size * DUPLICATE_RATE)
        duplicates = [rnd.choice(chunk) for _ in range(num_duplicates)]
        chunk.extend(duplicates)

        # Convert chunk to DataFrame and write to CSV
        df_chunk = pd.DataFrame(chunk)
        df_chunk.to_csv(f, header=first_chunk, index=False)

        rows_written += batch_size
        first_chunk = False

        print(f"Written {rows_written:,} / {NUM_ROWS:,} rows...")

print(f"\nDone! File saved to: {OUTPUT_FILE}")
import pandas as pd
df = pd.read_csv("data/factory_inventory.csv", nrows=5)
print(df)
