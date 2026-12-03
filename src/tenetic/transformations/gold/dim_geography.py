from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp

spark = SparkSession.builder.getOrCreate()
SILVER = "workspace.tenetic_silver"
GOLD = "workspace.tenetic_gold"


def build_dim_geography() -> None:
    df = spark.table(f"{SILVER}.silver_geography")
    drop_cols = [c for c in ["_cleaned_at"] if c in df.columns]
    dim = df.drop(*drop_cols).withColumn("_gold_updated_at", current_timestamp())
    dim.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
        f"{GOLD}.dim_geography"
    )
    print(f"dim_geography: {dim.count():,} rows")


if __name__ == "__main__":
    build_dim_geography()
