from pyspark.sql import SparkSession
from pyspark.sql.functions import col, trim, upper, expr, current_timestamp

spark = SparkSession.builder.getOrCreate()

BRONZE = "workspace.tenetic_bronze"
SILVER = "workspace.tenetic_silver"


def clean_panel_sessions() -> None:
    df = spark.table(f"{BRONZE}.bronze_panel_sessions")

    cleaned = (
        df.drop("_ingested_at", "_source_file")
        .withColumn("session_id", trim(col("session_id")))
        .withColumn("property_id", trim(upper(col("property_id"))))
        .withColumn("geo_id", trim(upper(col("geo_id"))))
        .withColumn("platform_id", trim(upper(col("platform_id"))))
        .filter(col("session_id").isNotNull() & (col("session_id") != ""))
        .dropDuplicates(["session_id"])
    )

    # Cast numeric/date fields dynamically if present
    if "duration_seconds" in cleaned.columns:
        cleaned = cleaned.withColumn(
            "duration_seconds", expr("try_cast(duration_seconds as long)")
        ).filter(col("duration_seconds").isNull() | (col("duration_seconds") >= 0))

    valid_props = spark.table(f"{SILVER}.silver_properties").select("property_id")
    valid_geos = spark.table(f"{SILVER}.silver_geography").select("geo_id")
    valid_plats = spark.table(f"{SILVER}.silver_platforms").select("platform_id")

    conformed = (
        cleaned.join(valid_props, on="property_id", how="inner")
        .join(valid_geos, on="geo_id", how="inner")
        .join(valid_plats, on="platform_id", how="inner")
        .withColumn("_cleaned_at", current_timestamp())
    )

    conformed.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
        f"{SILVER}.silver_panel_sessions"
    )
    print(f"silver_panel_sessions: {conformed.count():,} rows")


if __name__ == "__main__":
    clean_panel_sessions()
