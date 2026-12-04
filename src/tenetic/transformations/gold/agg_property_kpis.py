from pyspark.sql import SparkSession
from pyspark.sql.window import Window
from pyspark.sql.functions import (
    col,
    lag,
    sum as spark_sum,
    dense_rank,
    round as spark_round,
    when,
    current_timestamp,
)

spark = SparkSession.builder.getOrCreate()
GOLD = "workspace.tenetic_gold"


def build_agg_property_kpis() -> None:
    fact = spark.table(f"{GOLD}.fact_audience_monthly")
    props = spark.table(f"{GOLD}.dim_property").select(
        "property_id", "property_name", "sub_category"
    )

    time_win = Window.partitionBy("property_id", "geo_id", "platform_id").orderBy("date_key")
    slice_win = Window.partitionBy("date_key", "geo_id", "platform_id")
    rank_win = Window.partitionBy("date_key", "geo_id", "platform_id").orderBy(
        col("unique_visitors").desc()
    )

    kpis = (
        fact.join(props, on="property_id", how="inner")
        .withColumn("prev_month_visitors", lag("unique_visitors", 1).over(time_win))
        .withColumn("prev_year_visitors", lag("unique_visitors", 12).over(time_win))
        .withColumn(
            "mom_audience_growth_pct",
            spark_round(
                when(
                    col("prev_month_visitors") > 0,
                    ((col("unique_visitors") - col("prev_month_visitors"))
                     / col("prev_month_visitors"))
                    * 100.0,
                ),
                2,
            ),
        )
        .withColumn(
            "yoy_audience_growth_pct",
            spark_round(
                when(
                    col("prev_year_visitors") > 0,
                    ((col("unique_visitors") - col("prev_year_visitors"))
                     / col("prev_year_visitors"))
                    * 100.0,
                ),
                2,
            ),
        )
        .withColumn("slice_total_visitors", spark_sum("unique_visitors").over(slice_win))
        .withColumn(
            "audience_share_pct",
            spark_round(
                when(
                    col("slice_total_visitors") > 0,
                    (col("unique_visitors") / col("slice_total_visitors")) * 100.0,
                ),
                2,
            ),
        )
        .withColumn("audience_rank", dense_rank().over(rank_win))
        .drop("prev_month_visitors", "prev_year_visitors", "slice_total_visitors")
        .withColumn("_gold_updated_at", current_timestamp())
    )

    kpis.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
        f"{GOLD}.agg_property_kpis"
    )
    print(f"agg_property_kpis: {kpis.count():,} rows")


if __name__ == "__main__":
    build_agg_property_kpis()