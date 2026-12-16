from pyspark.sql import SparkSession

REQUIRED_TABLES = [
    "workspace.tenetic_platinum.plat_executive_kpis",
    "workspace.tenetic_platinum.plat_platform_performance",
    "workspace.tenetic_platinum.plat_regional_audience",
    "workspace.tenetic_platinum.plat_category_benchmarks",
    "workspace.tenetic_platinum.plat_content_engagement",
]

STATEMENTS = [
    """
    COMMENT ON TABLE workspace.tenetic_platinum.plat_executive_kpis IS
    'Executive summary of monthly digital property rankings, deduplicated total digital unique visitors (in thousands), market share %, and MoM/YoY growth.'
    """,
    """
    ALTER TABLE workspace.tenetic_platinum.plat_executive_kpis
    ALTER COLUMN unique_visitors_000s COMMENT 'Deduplicated Total Digital unique audience in thousands. NON-ADDITIVE across months: never sum across multiple months.'
    """,
    """
    ALTER TABLE workspace.tenetic_platinum.plat_executive_kpis
    ALTER COLUMN is_latest_month COMMENT 'TRUE for the most recent reporting month. Default filter is_latest_month = TRUE when user omits a date.'
    """,
    """
    COMMENT ON TABLE workspace.tenetic_platinum.plat_platform_performance IS
    'Cross-device audience and reach performance across Desktop, Mobile Web, Mobile App, and Total Digital.'
    """,
    """
    ALTER TABLE workspace.tenetic_platinum.plat_platform_performance
    ALTER COLUMN unique_visitors_000s COMMENT 'Unique visitors in thousands per platform. NON-ADDITIVE across platforms; filter is_total_digital = TRUE for overall totals.'
    """,
    """
    ALTER TABLE workspace.tenetic_platinum.plat_platform_performance
    ALTER COLUMN avg_reach_pct COMMENT 'Average percentage of digital population reached (0-100). Always aggregate with AVG(), never SUM().'
    """,
    """
    COMMENT ON TABLE workspace.tenetic_platinum.plat_regional_audience IS
    'Country and region property audience and reach percentages, pre-filtered to deduplicated Total Digital users.'
    """,
    """
    COMMENT ON TABLE workspace.tenetic_platinum.plat_category_benchmarks IS
    'Industry vertical (sub_category) audience benchmarks across countries, pre-filtered to Total Digital.'
    """,
    """
    COMMENT ON TABLE workspace.tenetic_platinum.plat_content_engagement IS
    'Content stickiness and session depth metrics including total visits (000s), visits per visitor, and reach %.'
    """,
]


def main() -> None:
    spark = SparkSession.builder.appName("Apply-Tenetic-Platinum-Metadata").getOrCreate()

    missing = [t for t in REQUIRED_TABLES if not spark.catalog.tableExists(t)]
    if missing:
        raise RuntimeError(
            f"Run 07_build_platinum_serving first. Missing tables: {', '.join(missing)}"
        )

    for stmt in STATEMENTS:
        spark.sql(stmt.strip())
    print("Applied Unity Catalog governance metadata to all 5 Platinum tables.")


if __name__ == "__main__":
    main()