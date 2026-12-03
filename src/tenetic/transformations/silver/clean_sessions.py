from pyspark.sql import SparkSession
from pyspark.sql.functions import col, trim, upper, lower, coalesce, expr, current_timestamp

spark = SparkSession.builder.getOrCreate()

BRONZE = "workspace.tenetic_bronze"
SILVER = "workspace.tenetic_silver"


def clean_panel_sessions() -> None:
    df = spark.table(f"{BRONZE}.bronze_panel_sessions")
    drop_cols = [c for c in ["_ingested_at", "_source_file", "_rescued_data"] if c in df.columns]

    cleaned = (
        df.drop(*drop_cols)
        .withColumn("session_id", trim(col("session_id")))
        .withColumn("property_id", trim(upper(col("property_id"))))
        .withColumn("geo_id", trim(upper(col("geo_id"))))
        .filter(col("session_id").isNotNull() & (col("session_id") != ""))
        .dropDuplicates(["session_id"])
    )

    if "machine_id" in cleaned.columns:
        cleaned = cleaned.withColumn("machine_id", trim(col("machine_id")))

    if "domain_url" in cleaned.columns:
        cleaned = cleaned.withColumn("domain_url", lower(trim(col("domain_url"))))

    if "duration_seconds" in cleaned.columns:
        cleaned = cleaned.withColumn(
            "duration_seconds", expr("try_cast(duration_seconds as long)")
        ).filter(col("duration_seconds").isNull() | (col("duration_seconds") >= 0))

    if "session_date" in cleaned.columns:
        cleaned = cleaned.withColumn(
            "session_date",
            coalesce(
                expr("try_to_date(trim(session_date), 'yyyy-MM-dd')"),
                expr("try_to_date(trim(session_date), 'MM/dd/yyyy')"),
                expr("try_to_date(trim(session_date), 'dd-MM-yyyy')"),
            ),
        )

    # Enforce referential integrity against valid Silver dimensions (property_id & geo_id)
    valid_props = spark.table(f"{SILVER}.silver_properties").select("property_id")
    valid_geos = spark.table(f"{SILVER}.silver_geography").select("geo_id")

    conformed = (
        cleaned.join(valid_props, on="property_id", how="inner")
        .join(valid_geos, on="geo_id", how="inner")
        .withColumn("_cleaned_at", current_timestamp())
    )

    conformed.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
        f"{SILVER}.silver_panel_sessions"
    )
    print(f"silver_panel_sessions: {conformed.count():,} rows")


if __name__ == "__main__":
    clean_panel_sessions()