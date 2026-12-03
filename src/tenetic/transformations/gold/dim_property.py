from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp

spark = SparkSession.builder.getOrCreate()
SILVER = "workspace.tenetic_silver"
GOLD = "workspace.tenetic_gold"


def build_dim_property() -> None:
    df = spark.table(f"{SILVER}.silver_properties")
    dim = df.select(
        col("property_id"),
        col("property_name"),
        col("sub_category"),
        col("domain_url"),
        current_timestamp().alias("_gold_updated_at"),
    )
    dim.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
        f"{GOLD}.dim_property"
    )
    print(f"dim_property: {dim.count():,} rows")


if __name__ == "__main__":
    build_dim_property()
