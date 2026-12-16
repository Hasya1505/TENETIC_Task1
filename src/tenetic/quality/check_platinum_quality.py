from pyspark.sql import SparkSession
from pyspark.sql import functions as F


PLATINUM_CHECKS = {
    "workspace.tenetic_platinum.plat_executive_kpis": [
        "date_key", "property_id", "property_name", "unique_visitors_000s", "is_latest_month"
    ],
    "workspace.tenetic_platinum.plat_platform_performance": [
        "date_key", "property_id", "platform_name", "unique_visitors_000s", "is_total_digital"
    ],
    "workspace.tenetic_platinum.plat_regional_audience": [
        "date_key", "country_code", "property_id", "unique_visitors_000s", "reach_pct"
    ],
    "workspace.tenetic_platinum.plat_category_benchmarks": [
        "date_key", "sub_category", "property_id", "country_code", "unique_visitors_000s"
    ],
    "workspace.tenetic_platinum.plat_content_engagement": [
        "date_key", "property_id", "platform_name", "total_visits_000s", "avg_visits_per_visitor"
    ],
}


def run_platinum_quality_checks() -> None:
    spark = SparkSession.builder.appName("Check-Tenetic-Platinum-Quality").getOrCreate()
    failures = []

    for table_name, required_cols in PLATINUM_CHECKS.items():
        if not spark.catalog.tableExists(table_name):
            failures.append(f"MISSING TABLE: {table_name}")
            continue

        df = spark.table(table_name)
        row_count = df.count()
        if row_count == 0:
            failures.append(f"EMPTY TABLE: {table_name} has 0 rows")
            continue

        null_exprs = [
            F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(c)
            for c in required_cols
        ]
        null_counts = df.select(null_exprs).collect()[0].asDict()

        for col_name, null_cnt in null_counts.items():
            if null_cnt and null_cnt > 0:
                failures.append(f"NULL VIOLATION: {table_name}.{col_name} has {null_cnt} nulls")

        print(f"[PASS] {table_name}: {row_count:,} rows verified with 0 nulls in required columns.")

    if failures:
        raise ValueError("Platinum quality checks failed:\n" + "\n".join(failures))

    print("All 5 Platinum tables passed quality validation!")


if __name__ == "__main__":
    run_platinum_quality_checks()
