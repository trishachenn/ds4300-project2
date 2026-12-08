import boto3
import os
import json
import re
import time
import csv
from pathlib import Path

endpoint = os.environ["AWS_ENDPOINT_URL"]
bucket = os.environ["AWS_BUCKET_NAME"]

s3 = boto3.client("s3", endpoint_url=endpoint)
glue = boto3.client("glue", endpoint_url=endpoint)
athena = boto3.client("athena", endpoint_url=endpoint)

database_name = "gold"

tables = [
    "country_year_development",
    "gdp_hdi_analysis",
    "regional_internet_hdi"
]

print("\n===== AWS GLUE DATABASE SETUP =====")

try:
    glue.create_database(
        DatabaseInput={
            "Name": database_name,
            "Description": "Curated development economics Iceberg tables"
        }
    )

    print("Created Glue database:", database_name)

except glue.exceptions.AlreadyExistsException:
    print("Glue database already exists:", database_name)


print("\n===== REGISTERING GOLD ICEBERG TABLES =====")

type_mapping = {
    "string": "string",
    "int": "int",
    "long": "bigint",
    "double": "double",
    "float": "float",
    "boolean": "boolean"
}

for table_name in tables:

    prefix = f"iceberg/gold/{table_name}/metadata/"

    metadata_files = []

    paginator = s3.get_paginator("list_objects_v2")

    for page in paginator.paginate(
        Bucket=bucket,
        Prefix=prefix
    ):
        for obj in page.get("Contents", []):
            key = obj["Key"]

            if re.search(r"/v\d+\.metadata\.json$", key):
                metadata_files.append(key)

    if not metadata_files:
        raise RuntimeError(
            f"No Iceberg metadata found for {table_name}"
        )

    latest_metadata = max(
        metadata_files,
        key=lambda key: int(
            re.search(r"/v(\d+)\.metadata\.json$", key).group(1)
        )
    )

    metadata_location = f"s3://{bucket}/{latest_metadata}"

    response = s3.get_object(
        Bucket=bucket,
        Key=latest_metadata
    )

    metadata = json.loads(response["Body"].read())

    current_schema_id = metadata["current-schema-id"]

    current_schema = next(
        schema
        for schema in metadata["schemas"]
        if schema["schema-id"] == current_schema_id
    )

    columns = []

    for field in current_schema["fields"]:
        columns.append({
            "Name": field["name"],
            "Type": type_mapping[field["type"]]
        })

    table_location = (
        f"s3://{bucket}/iceberg/gold/{table_name}/"
    )

    table_input = {
        "Name": table_name,
        "TableType": "EXTERNAL_TABLE",
        "Parameters": {
            "table_type": "ICEBERG",
            "metadata_location": metadata_location
        },
        "StorageDescriptor": {
            "Columns": columns,
            "Location": table_location
        }
    }

    try:
        glue.create_table(
            DatabaseName=database_name,
            TableInput=table_input
        )

        print(f"\nRegistered table: {table_name}")

    except glue.exceptions.AlreadyExistsException:

        glue.update_table(
            DatabaseName=database_name,
            TableInput=table_input
        )

        print(f"\nUpdated table: {table_name}")

    print("Table location:", table_location)
    print("Metadata location:", metadata_location)
    print("Columns:")

    for column in columns:
        print(f"  {column['Name']}: {column['Type']}")


print("\n===== GLUE CATALOG VALIDATION =====")

registered_tables = glue.get_tables(
    DatabaseName=database_name
)["TableList"]

registered_names = {
    table["Name"]
    for table in registered_tables
}

for table_name in tables:

    if table_name not in registered_names:
        raise RuntimeError(
            f"Missing Glue table: {table_name}"
        )

    table = glue.get_table(
        DatabaseName=database_name,
        Name=table_name
    )["Table"]

    parameters = table["Parameters"]

    if parameters.get("table_type") != "ICEBERG":
        raise RuntimeError(
            f"Incorrect table type: {table_name}"
        )

    metadata_location = parameters["metadata_location"]

    metadata_key = metadata_location.split("/", 3)[3]

    s3.head_object(
        Bucket=bucket,
        Key=metadata_key
    )

    print(f"{database_name}.{table_name}: PASS")
    print("  Table format: ICEBERG")
    print("  Metadata location:", metadata_location)

print("\nTotal required Gold tables registered:", len(tables))
print("Glue catalog validation: PASS")
print("Glue registration completed successfully!")


# Execute an Athena query and retrieve its results

def execute_query(query):

    response = athena.start_query_execution(
        QueryString=query,
        QueryExecutionContext={
            "Database": database_name
        },
        ResultConfiguration={
            "OutputLocation": f"s3://{bucket}/athena-results/"
        },
        WorkGroup="primary"
    )

    query_id = response["QueryExecutionId"]

    print("Query execution ID:", query_id)

    for attempt in range(120):

        response = athena.get_query_execution(
            QueryExecutionId=query_id
        )

        status = response["QueryExecution"]["Status"]
        state = status["State"]

        if state == "SUCCEEDED":
            print("Query status: SUCCEEDED")
            break

        if state in ["FAILED", "CANCELLED"]:
            raise RuntimeError(
                status.get("StateChangeReason", state)
            )

        time.sleep(5)

    else:
        raise RuntimeError("Athena query timed out")

    rows = []

    paginator = athena.get_paginator("get_query_results")

    for page in paginator.paginate(
        QueryExecutionId=query_id
    ):
        for row in page["ResultSet"]["Rows"]:

            values = [
                cell.get("VarCharValue", "")
                for cell in row["Data"]
            ]

            rows.append(values)

    return rows


print("\n===== ATHENA ICEBERG TABLE VALIDATION =====")

expected_counts = {
    "country_year_development": 5940,
    "gdp_hdi_analysis": 5863,
    "regional_internet_hdi": 170
}

for table_name, expected in expected_counts.items():

    print(f"\nQuerying gold.{table_name}")

    rows = execute_query(
        f"SELECT COUNT(*) FROM gold.{table_name}"
    )

    actual = int(rows[1][0])

    print("Expected records:", expected)
    print("Actual records:", actual)

    if actual != expected:
        raise RuntimeError(
            f"Record count mismatch for {table_name}"
        )

    print("Validation: PASS")

print("\nAthena Iceberg validation: PASS")


# Define the three analytical queries

queries = [
    {
        "file": "query1.sql",
        "name": "Regional GDP and HDI Analysis",
        "description": (
            "Compare GDP per capita, HDI and their "
            "correlation across geographic regions in 2023."
        )
    },
    {
        "file": "query2.sql",
        "name": "High HDI with Lower GDP per Capita",
        "description": (
            "Identify countries with very high HDI and "
            "below-average GDP per capita in 2023."
        )
    },
    {
        "file": "query3.sql",
        "name": "Regional Internet Access and HDI",
        "description": (
            "Compare average internet usage and HDI "
            "across geographic regions in 2023."
        )
    }
]


print("\n===== CREATING ATHENA SAVED QUERIES =====")

# Find existing saved queries to avoid duplicates

existing_queries = {}

paginator = athena.get_paginator("list_named_queries")

for page in paginator.paginate(WorkGroup="primary"):

    for named_query_id in page.get("NamedQueryIds", []):

        saved_query = athena.get_named_query(
            NamedQueryId=named_query_id
        )["NamedQuery"]

        if saved_query["Database"] == database_name:

            existing_queries[saved_query["Name"]] = (
                named_query_id
            )


saved_query_ids = []

for query in queries:

    sql_path = Path("sql") / query["file"]
    sql_text = sql_path.read_text().strip()

    if not sql_text:
        raise RuntimeError(f"Empty SQL file: {sql_path}")

    query["sql"] = sql_text

    if query["name"] in existing_queries:

        named_query_id = existing_queries[query["name"]]

        athena.update_named_query(
            NamedQueryId=named_query_id,
            Name=query["name"],
            Description=query["description"],
            QueryString=sql_text
        )

        print("\nUpdated saved query:", query["name"])

    else:

        response = athena.create_named_query(
            Name=query["name"],
            Description=query["description"],
            Database=database_name,
            QueryString=sql_text,
            WorkGroup="primary"
        )

        named_query_id = response["NamedQueryId"]

        print("\nCreated saved query:", query["name"])

    saved_query_ids.append(named_query_id)

    print("SQL file:", query["file"])
    print("Named query ID:", named_query_id)


print("\n===== SAVED QUERY VALIDATION =====")

for query_id, query in zip(saved_query_ids, queries):

    saved_query = athena.get_named_query(
        NamedQueryId=query_id
    )["NamedQuery"]

    if saved_query["Name"] != query["name"]:
        raise RuntimeError("Saved query name mismatch")

    if saved_query["Database"] != database_name:
        raise RuntimeError("Saved query database mismatch")

    if saved_query["QueryString"].strip() != query["sql"]:
        raise RuntimeError("Saved query SQL mismatch")

    print(f"{saved_query['Name']}: PASS")

print("\nTotal required Athena saved queries:", len(saved_query_ids))
print("Saved query validation: PASS")


# Execute the analytical queries and save the results

print("\n===== ANALYTICAL QUERY RESULTS =====")

output_dir = Path("outputs/athena")
output_dir.mkdir(parents=True, exist_ok=True)

for number, query in enumerate(queries, start=1):

    print(f"\n===== QUERY {number}: {query['name']} =====")

    rows = execute_query(query["sql"])

    if len(rows) <= 1:
        raise RuntimeError(
            f"No data returned for query {number}"
        )

    output_file = output_dir / f"query{number}_results.csv"

    with open(output_file, "w", newline="") as file:

        writer = csv.writer(file)
        writer.writerows(rows)

    # Print results in a readable table

    widths = [
        max(
            len(row[i]) if i < len(row) else 0
            for row in rows
        )
        for i in range(len(rows[0]))
    ]

    for index, row in enumerate(rows):

        print(
            " | ".join(
                value.ljust(width)
                for value, width in zip(row, widths)
            )
        )

        if index == 0:
            print("-+-".join("-" * width for width in widths))

    print("\nData records returned:", len(rows) - 1)
    print("Results saved to:", output_file)
    print("Query execution: PASS")


print("\n===== SERVING LAYER SUMMARY =====")
print("Gold Iceberg tables registered:", len(tables))
print("Athena saved queries:", len(saved_query_ids))
print("Analytical queries executed:", len(queries))
print("Glue catalog validation: PASS")
print("Athena Iceberg validation: PASS")
print("Saved query validation: PASS")
print("Analytical query execution: PASS")
print("Serving layer completed successfully!")