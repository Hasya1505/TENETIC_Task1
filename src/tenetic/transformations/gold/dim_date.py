from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    year,
    quarter,
    month,
    date_format,
    concat,
    lit,
    current_timestamp,
)

spark = SparkSession.builder.getOrCreate()
SILVER = "workspace.tenetic_silver"
GOLD = "workspace.tenetic_gold"


def build_dim_date() -> None:
    dates = spark.table(f"{SILVER}.silver_audience_monthly").select("report_month").distinct()
    dim = dates.select(
        col("report_month").alias("date_key"),
        year("report_month").alias("year"),
        quarter("report_month").alias("quarter"),
        concat(lit("Q"), quarter("report_month"), lit(" "), year("report_month")).alias(
            "year_quarter"
        ),
        month("report_month").alias("month_num"),
        date_format("report_month", "MMMM").alias("month_name"),
        date_format("report_month", "yyyy-MM").alias("year_month"),
        current_timestamp().alias("_gold_updated_at"),
    ).orderBy("date_key")

    dim.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
        f"{GOLD}.dim_date"
    )
    print(f"dim_date: {dim.count():,} rows")


if __name__ == "__main__":
    build_dim_date()
