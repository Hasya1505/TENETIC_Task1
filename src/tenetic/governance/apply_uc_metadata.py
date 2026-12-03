from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()
GOLD = "workspace.tenetic_gold"

STATEMENTS = [
    f"COMMENT ON TABLE {GOLD}.dim_property IS 'Master dimension of digital media properties, websites, and apps tracked by Comscore Intelligence.'",
    f"COMMENT ON TABLE {GOLD}.dim_geography IS 'Geographic market and region dimension for regional audience breakdowns.'",
    f"COMMENT ON TABLE {GOLD}.dim_platform IS 'Device and platform classification (Desktop, Mobile, Total Digital). Filter to total/all platform when querying overall property audience to avoid double counting.'",
    f"COMMENT ON TABLE {GOLD}.dim_date IS 'Calendar dimension mapping report month dates to Year, Quarter, Year-Quarter, and Month Name.'",
    f"COMMENT ON TABLE {GOLD}.fact_audience_monthly IS 'Grain-locked monthly audience metrics per property, geography, and platform.'",
    f"COMMENT ON TABLE {GOLD}.agg_property_kpis IS 'Pre-computed monthly KPI summary table containing MoM growth %, YoY growth %, audience share %, and audience rank.'",
    f"ALTER TABLE {GOLD}.dim_property ALTER COLUMN property_name COMMENT 'Human-readable media brand or website name (synonyms: site, brand, publisher).'",
    f"ALTER TABLE {GOLD}.dim_property ALTER COLUMN sub_category COMMENT 'Industry vertical or content category of the digital property.'",
    f"ALTER TABLE {GOLD}.fact_audience_monthly ALTER COLUMN unique_visitors COMMENT 'Total deduplicated monthly unique visitors (exact user count).'",
    f"ALTER TABLE {GOLD}.fact_audience_monthly ALTER COLUMN reach_pct COMMENT 'Percentage of active digital population reached (0-100). Non-additive: always use AVG(reach_pct), never SUM.'",
    f"ALTER TABLE {GOLD}.agg_property_kpis ALTER COLUMN mom_audience_growth_pct COMMENT 'Month-over-Month percentage change in unique visitors compared to the prior month.'",
    f"ALTER TABLE {GOLD}.agg_property_kpis ALTER COLUMN yoy_audience_growth_pct COMMENT 'Year-over-Year percentage change in unique visitors compared to 12 months prior.'",
    f"ALTER TABLE {GOLD}.agg_property_kpis ALTER COLUMN audience_rank COMMENT 'Rank of property by unique visitors within the same month, geography, and platform (1 = highest).'",
]

for stmt in STATEMENTS:
    spark.sql(stmt)

print("Unity Catalog comments applied to all 6 Gold tables.")
