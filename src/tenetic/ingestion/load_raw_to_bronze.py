from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp, lit

spark = SparkSession.builder.getOrCreate()

RAW_VOLUME = "/Volumes/workspace/default/tenetic_raw"
BRONZE_SCHEMA = "workspace.tenetic_bronze"

TABLES = {
    "bronze_properties": "raw_comscore_properties.csv",
    "bronze_geography": "raw_comscore_geography.csv",
    "bronze_platforms": "raw_comscore_platforms.csv",
    "bronze_audience_monthly": "raw_comscore_audience_monthly.csv",
    "bronze_panel_sessions": "raw_comscore_panel_sessions.csv",
}

for table_name, file_name in TABLES.items():
    file_path = f"{RAW_VOLUME}/{file_name}"
    df = (
        spark.read.option("header", "true")
        .option("inferSchema", "true")
        .csv(file_path)
        .withColumn("_ingested_at", current_timestamp())
        .withColumn("_source_file", lit(file_name))
    )
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
        f"{BRONZE_SCHEMA}.{table_name}"
    )
    print(f"Loaded {BRONZE_SCHEMA}.{table_name}: {df.count():,} rows")
