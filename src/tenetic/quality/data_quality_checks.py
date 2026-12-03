from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count

spark = SparkSession.builder.getOrCreate()
SILVER = "workspace.tenetic_silver"


def assert_unique_key(table_name: str, key_cols: list[str]) -> None:
    df = spark.table(f"{SILVER}.{table_name}")
    dupes = df.groupBy(*key_cols).agg(count("*").alias("cnt")).filter(col("cnt") > 1).count()
    assert dupes == 0, f"DQ FAILED: {table_name} has {dupes} duplicate keys on {key_cols}"
    print(f"PASS: {table_name} unique key check {key_cols}")


def assert_non_empty(table_name: str) -> None:
    rows = spark.table(f"{SILVER}.{table_name}").count()
    assert rows > 0, f"DQ FAILED: {table_name} is empty (0 rows)"
    print(f"PASS: {table_name} row count = {rows:,}")


if __name__ == "__main__":
    for tbl in [
        "silver_properties",
        "silver_geography",
        "silver_platforms",
        "silver_audience_monthly",
        "silver_panel_sessions",
    ]:
        assert_non_empty(tbl)

    assert_unique_key("silver_properties", ["property_id"])
    assert_unique_key("silver_geography", ["geo_id"])
    assert_unique_key("silver_platforms", ["platform_id"])
    assert_unique_key(
        "silver_audience_monthly", ["report_month", "property_id", "geo_id", "platform_id"]
    )
    assert_unique_key("silver_panel_sessions", ["session_id"])
    print("\nALL SILVER DATA QUALITY GATES PASSED.")
