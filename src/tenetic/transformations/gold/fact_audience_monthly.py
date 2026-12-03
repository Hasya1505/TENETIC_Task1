from pyspark.sql import SparkSession
from pyspark.sql.functions import col, round as spark_round, when, current_timestamp

spark = SparkSession.builder.getOrCreate()
SILVER = "workspace.tenetic_silver"
GOLD = "workspace.tenetic_gold"


def build_fact_audience_monthly() -> None:
    df = spark.table(f"{SILVER}.silver_audience_monthly")

    fact = df.select(
        col("report_month").alias("date_key"),
        col("property_id"),
        col("geo_id"),
        col("platform_id"),
        col("unique_visitors_000s"),
        (col("unique_visitors_000s") * 1000).cast("long").alias("unique_visitors"),
        col("total_visits_000s"),
        (col("total_visits_000s") * 1000).cast("long").alias("total_visits"),
        col("reach_pct"),
        spark_round(
            when(
                col("unique_visitors_000s") > 0,
                col("total_visits_000s") / col("unique_visitors_000s"),
            ),
            2,
        ).alias("visits_per_visitor"),
        current_timestamp().alias("_gold_updated_at"),
    )

    fact.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
        f"{GOLD}.fact_audience_monthly"
    )
    print(f"fact_audience_monthly: {fact.count():,} rows")


if __name__ == "__main__":
    build_fact_audience_monthly()
