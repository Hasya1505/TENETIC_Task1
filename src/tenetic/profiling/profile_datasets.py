from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, when, isnan

spark = SparkSession.builder.getOrCreate()
BRONZE_SCHEMA = "workspace.tenetic_bronze"

TABLES = [
    "bronze_properties",
    "bronze_geography",
    "bronze_platforms",
    "bronze_audience_monthly",
    "bronze_panel_sessions",
]

for tbl in TABLES:
    df = spark.table(f"{BRONZE_SCHEMA}.{tbl}")
    total_rows = df.count()
    print(f"\n=== {tbl.upper()} ({total_rows:,} rows) ===")
    df.printSchema()

    null_exprs = [
        count(when(col(c).isNull() | (col(c).cast("string") == ""), c)).alias(c)
        for c in df.columns
        if not c.startswith("_")
    ]
    df.select(null_exprs).show(truncate=False)
