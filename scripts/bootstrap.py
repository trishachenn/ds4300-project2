import csv
import json
import psycopg2

from psycopg2 import sql
from pymongo import MongoClient
from pathlib import Path

data = Path("data")

# Connect to PostgreSQL
conn = psycopg2.connect(
    host="postgres",
    dbname="development",
    user="student",
    password="student"
)

cursor = conn.cursor()


# Function to load a CSV into PostgreSQL
def load_csv(filename, table):

    path = data / filename

    # Read the column names
    with open(path, encoding="utf-8-sig") as file:
        columns = next(csv.reader(file))

    # Remove the old table if it exists
    cursor.execute(
        sql.SQL("DROP TABLE IF EXISTS {}").format(
            sql.Identifier(table)
        )
    )

    # Create the table
    column_definitions = sql.SQL(", ").join(
        sql.SQL("{} TEXT").format(
            sql.Identifier(column)
        )
        for column in columns
    )

    cursor.execute(
        sql.SQL("CREATE TABLE {} ({})").format(
            sql.Identifier(table),
            column_definitions
        )
    )

    # Load the CSV
    with open(path, encoding="utf-8-sig") as file:

        cursor.copy_expert(
            sql.SQL(
                "COPY {} FROM STDIN WITH CSV HEADER"
            ).format(
                sql.Identifier(table)
            ).as_string(conn),
            file
        )

    conn.commit()

    # Count the rows
    cursor.execute(
        sql.SQL("SELECT COUNT(*) FROM {}").format(
            sql.Identifier(table)
        )
    )

    count = cursor.fetchone()[0]

    print(f"{table}: {count:,} rows loaded")

    return count


# Dataset 1: WDI
print("Loading WDI into PostgreSQL...")

wdi_count = load_csv(
    "WDICSV.csv",
    "wdi_raw"
)


# Dataset 2: REST Countries
print("Loading REST Countries into MongoDB...")

client = MongoClient("mongodb://mongo:27017")

db = client["development"]

collection = db["countries_raw"]

with open(data / "countries.json") as file:
    countries = json.load(file)

collection.delete_many({})

collection.insert_many(countries)

countries_count = collection.count_documents({})

print(f"countries_raw: {countries_count:,} documents loaded")


# Dataset 3: HDI
print("Loading HDI into PostgreSQL...")

hdi_count = load_csv(
    "hdi.csv",
    "hdi_raw"
)


# Record baseline counts
counts = {
    "wdi": wdi_count,
    "countries": countries_count,
    "hdi": hdi_count
}

Path("outputs").mkdir(exist_ok=True)

with open("outputs/baseline_counts.json", "w") as file:
    json.dump(counts, file, indent=2)


# Display baseline counts
print("\n===== BASELINE COUNTS =====")
print(f"WDI:            {wdi_count:,} rows")
print(f"REST Countries: {countries_count:,} documents")
print(f"HDI:            {hdi_count:,} rows")
print("===========================")

cursor.close()
conn.close()
client.close()

print("All source databases loaded successfully!")