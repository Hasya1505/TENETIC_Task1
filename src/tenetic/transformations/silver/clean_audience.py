from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    trim,
    upper,
    coalesce,
    to_date,
    concat,
    lit,
    expr,
    current_timestamp,
)

spark = SparkSession.builder.getOrCreate()

BRONZE = "workspace.tenetic_bronze"
SILVER = "workspace.tenetic_silver"


def clean_audience_monthly() -> None:
    df = spark.table(f"{BRONZE}.bronze_audience_monthly")

    # Normalize report_period (supports 'YYYY-MM' or 'YYYY-MM-DD') to first day of month DATE
    parsed_date = coalesce(
        to_date(trim(col("report_period")), "yyyy-MM-dd"),
        to_date(concat(trim(col("report_period")), lit("-01")), "yyyy-MM-dd"),
    )

    cleaned = (
        df.drop("_ingested_at", "_source_file")
        .withColumn("report_month", parsed_date)
        .withColumn("property_id", trim(upper(col("property_id"))))
        .withColumn("geo_id", trim(upper(col("geo_id"))))
        .withColumn("platform_id", trim(upper(col("platform_id"))))
        .withColumn("unique_visitors_000s", expr("try_cast(unique_visitors_000s as double)"))
        .withColumn("reach_pct", expr("try_cast(reach_pct as double)"))
        .withColumn("total_visits_000s", expr("try_cast(total_visits_000s as double)"))
        .withColumn(
            "total_minutes_000s",
            expr("try_cast(total_minutes_000s as double)")
            if "total_minutes_000s" in df.columns
            else lit(None).cast("double"),
        )
        # Filter invalid keys and impossible negative metrics
        .filter(
            col("report_month").isNotNull()
            & col("property_id").isNotNull()
            & col("geo_id").isNotNull()
            & col("platform_id").isNotNull()
            & (col("unique_visitors_000s") >= 0)
            & (col("reach_pct").between(0.0, 100.0))
        )
        # Enforce composite grain uniqueness
        .dropDuplicates(["report_month", "property_id", "geo_id", "platform_id"])
    )

    # Enforce referential integrity against cleaned Silver dimensions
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
        f"{SILVER}.silver_audience_monthly"
    )
    print(f"silver_audience_monthly: {conformed.count():,} rows")


if __name__ == "__main__":
    clean_audience_monthly()
