from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def build_all_platinum_tables(
    spark: SparkSession,
    gold_schema: str = "workspace.tenetic_gold",
    platinum_schema: str = "workspace.tenetic_platinum",
) -> dict:
    """
    Builds 5 single-resource, AI-ready Platinum tables in workspace.tenetic_platinum
    from workspace.tenetic_gold so each Databricks Genie Agent queries 1 flat table.
    """
    spark.sql(
        f"CREATE SCHEMA IF NOT EXISTS {platinum_schema} "
        "COMMENT 'AI-ready single-table serving layer for Tenetic Genie Agents'"
    )

    # Load Gold tables
    agg_kpis = spark.table(f"{gold_schema}.agg_property_kpis")
    fact_aud = spark.table(f"{gold_schema}.fact_audience_monthly")
    dim_prop = spark.table(f"{gold_schema}.dim_property")
    dim_geo = spark.table(f"{gold_schema}.dim_geography")
    dim_plat = spark.table(f"{gold_schema}.dim_platform")
    dim_date = spark.table(f"{gold_schema}.dim_date")

    latest_date_key = dim_date.agg(F.max("date_key")).collect()[0][0]
    row_counts = {}

    # -------------------------------------------------------------------------
    # 1. plat_executive_kpis -> Agent 1: Executive & Leadership Agent
    # -------------------------------------------------------------------------
    plat_exec = (
        agg_kpis.alias("k")
        .join(dim_prop.alias("p"), "property_id", "inner")
        .join(dim_date.alias("d"), "date_key", "inner")
        .select(
            F.col("d.date_key"),
            F.col("d.report_month"),
            F.col("d.year"),
            F.col("d.quarter"),
            F.col("d.month_name"),
            (F.col("d.date_key") == F.lit(latest_date_key)).alias("is_latest_month"),
            F.col("p.property_id"),
            F.col("p.property_name"),
            F.col("p.parent_entity_name"),
            F.col("p.category"),
            F.col("p.sub_category"),
            F.col("k.unique_visitors_000s"),
            F.col("k.audience_share_pct"),
            F.col("k.mom_growth_pct"),
            F.col("k.yoy_growth_pct"),
            F.col("k.property_rank"),
        )
    )
    exec_table = f"{platinum_schema}.plat_executive_kpis"
    plat_exec.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(exec_table)
    row_counts[exec_table] = spark.table(exec_table).count()

    # -------------------------------------------------------------------------
    # 2. plat_platform_performance -> Agent 2: Product & Platform Strategy Agent
    # -------------------------------------------------------------------------
    plat_platform = (
        fact_aud.alias("f")
        .join(dim_plat.alias("pl"), "platform_id", "inner")
        .join(dim_prop.alias("p"), "property_id", "inner")
        .join(dim_date.alias("d"), "date_key", "inner")
        .groupBy(
            "d.date_key", "d.report_month", "d.year", "d.quarter",
            "p.property_id", "p.property_name", "p.category",
            "pl.platform_id", "pl.platform_name", "pl.device_type",
        )
        .agg(
            F.round(F.sum("f.unique_visitors_000s"), 2).alias("unique_visitors_000s"),
            F.round(F.avg("f.reach_pct"), 2).alias("avg_reach_pct"),
            F.round(F.sum("f.total_visits_000s"), 2).alias("total_visits_000s"),
        )
        .withColumn("is_total_digital", F.lower(F.col("platform_name")).contains("total"))
        .withColumn("is_latest_month", F.col("date_key") == F.lit(latest_date_key))
    )
    plat_table = f"{platinum_schema}.plat_platform_performance"
    plat_platform.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(plat_table)
    row_counts[plat_table] = spark.table(plat_table).count()

    # -------------------------------------------------------------------------
    # 3. plat_regional_audience -> Agent 3: Regional Marketing & Growth Agent
    # Pre-filtered to Total Digital so regional totals never double-count devices
    # -------------------------------------------------------------------------
    plat_regional = (
        fact_aud.alias("f")
        .join(dim_plat.alias("pl"), "platform_id", "inner")
        .join(dim_geo.alias("g"), "geo_id", "inner")
        .join(dim_prop.alias("p"), "property_id", "inner")
        .join(dim_date.alias("d"), "date_key", "inner")
        .filter(F.lower(F.col("pl.platform_name")).contains("total"))
        .select(
            F.col("d.date_key"),
            F.col("d.report_month"),
            F.col("d.year"),
            F.col("d.quarter"),
            (F.col("d.date_key") == F.lit(latest_date_key)).alias("is_latest_month"),
            F.col("g.geo_id"),
            F.col("g.country_code"),
            F.col("g.country_name"),
            F.col("g.region"),
            F.col("p.property_id"),
            F.col("p.property_name"),
            F.col("p.category"),
            F.col("f.unique_visitors_000s"),
            F.col("f.reach_pct"),
        )
    )
    reg_table = f"{platinum_schema}.plat_regional_audience"
    plat_regional.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(reg_table)
    row_counts[reg_table] = spark.table(reg_table).count()

    # -------------------------------------------------------------------------
    # 4. plat_category_benchmarks -> Agent 4: Media & Category Intelligence Agent
    # -------------------------------------------------------------------------
    plat_category = (
        fact_aud.alias("f")
        .join(dim_plat.alias("pl"), "platform_id", "inner")
        .join(dim_geo.alias("g"), "geo_id", "inner")
        .join(dim_prop.alias("p"), "property_id", "inner")
        .join(dim_date.alias("d"), "date_key", "inner")
        .filter(F.lower(F.col("pl.platform_name")).contains("total"))
        .select(
            F.col("d.date_key"),
            F.col("d.report_month"),
            F.col("d.year"),
            F.col("d.quarter"),
            (F.col("d.date_key") == F.lit(latest_date_key)).alias("is_latest_month"),
            F.col("p.parent_entity_name"),
            F.col("p.property_id"),
            F.col("p.property_name"),
            F.col("p.category"),
            F.col("p.sub_category"),
            F.col("g.country_code"),
            F.col("g.country_name"),
            F.col("f.unique_visitors_000s"),
            F.col("f.reach_pct"),
            F.col("f.total_page_views_000s"),
        )
    )
    cat_table = f"{platinum_schema}.plat_category_benchmarks"
    plat_category.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(cat_table)
    row_counts[cat_table] = spark.table(cat_table).count()

    # -------------------------------------------------------------------------
    # 5. plat_content_engagement -> Agent 5: Engagement & Content Analytics Agent
    # -------------------------------------------------------------------------
    plat_engagement = (
        fact_aud.alias("f")
        .join(dim_plat.alias("pl"), "platform_id", "inner")
        .join(dim_prop.alias("p"), "property_id", "inner")
        .join(dim_date.alias("d"), "date_key", "inner")
        .groupBy(
            "d.date_key", "d.report_month", "d.year", "d.quarter",
            "p.property_id", "p.property_name", "p.category",
            "pl.platform_name",
        )
        .agg(
            F.round(F.sum("f.unique_visitors_000s"), 2).alias("unique_visitors_000s"),
            F.round(F.sum("f.total_minutes_000s"), 2).alias("total_minutes_000s"),
            F.round(F.sum("f.total_page_views_000s"), 2).alias("total_page_views_000s"),
            F.round(F.avg("f.avg_visits_per_visitor"), 2).alias("avg_visits_per_visitor"),
        )
        .withColumn(
            "minutes_per_visitor",
            F.when(
                F.col("unique_visitors_000s") > 0,
                F.round(F.col("total_minutes_000s") / F.col("unique_visitors_000s"), 2),
            ).otherwise(0.0),
        )
        .withColumn("is_latest_month", F.col("date_key") == F.lit(latest_date_key))
    )
    eng_table = f"{platinum_schema}.plat_content_engagement"
    plat_engagement.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(eng_table)
    row_counts[eng_table] = spark.table(eng_table).count()

    return row_counts
