from pyspark.sql import SparkSession
from pyspark.sql.functions import col, trim, upper, initcap, current_timestamp

spark = SparkSession.builder.getOrCreate()

BRONZE = "workspace.tenetic_bronze"
SILVER = "workspace.tenetic_silver"


def clean_properties() -> None:
    df = spark.table(f"{BRONZE}.bronze_properties")
    cleaned = (
        df.drop("_ingested_at", "_source_file")
        .withColumn("property_id", trim(upper(col("property_id"))))
        .withColumn("property_name", trim(col("property_name")))
        .withColumn("category", initcap(trim(col("category"))))
        .filter(col("property_id").isNotNull() & (col("property_id") != ""))
        .dropDuplicates(["property_id"])
        .withColumn("_cleaned_at", current_timestamp())
    )
    cleaned.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
        f"{SILVER}.silver_properties"
    )
    print(f"silver_properties: {cleaned.count():,} rows")


def clean_geography() -> None:
    df = spark.table(f"{BRONZE}.bronze_geography")
    cleaned = (
        df.drop("_ingested_at", "_source_file")
        .withColumn("geo_id", trim(upper(col("geo_id"))))
        .filter(col("geo_id").isNotNull() & (col("geo_id") != ""))
        .dropDuplicates(["geo_id"])
        .withColumn("_cleaned_at", current_timestamp())
    )
    cleaned.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
        f"{SILVER}.silver_geography"
    )
    print(f"silver_geography: {cleaned.count():,} rows")


def clean_platforms() -> None:
    df = spark.table(f"{BRONZE}.bronze_platforms")
    cleaned = (
        df.drop("_ingested_at", "_source_file")
        .withColumn("platform_id", trim(upper(col("platform_id"))))
        .filter(col("platform_id").isNotNull() & (col("platform_id") != ""))
        .dropDuplicates(["platform_id"])
        .withColumn("_cleaned_at", current_timestamp())
    )
    cleaned.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
        f"{SILVER}.silver_platforms"
    )
    print(f"silver_platforms: {cleaned.count():,} rows")


if __name__ == "__main__":
    clean_properties()
    clean_geography()
    clean_platforms()
