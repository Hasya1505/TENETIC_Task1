-- Q1: Top 5 properties by audience in the latest month
SELECT property_name, sub_category, unique_visitors, reach_pct, audience_rank
FROM workspace.tenetic_gold.agg_property_kpis
WHERE date_key = (SELECT MAX(date_key) FROM workspace.tenetic_gold.dim_date)
ORDER BY unique_visitors DESC
LIMIT 5;

-- Q2: Year-over-Year and Month-over-Month audience growth by property
SELECT date_key, property_name, unique_visitors, mom_audience_growth_pct, yoy_audience_growth_pct
FROM workspace.tenetic_gold.agg_property_kpis
WHERE yoy_audience_growth_pct IS NOT NULL
ORDER BY date_key DESC, yoy_audience_growth_pct DESC
LIMIT 10;

-- Q3: Category-level audience and average reach breakdown
SELECT p.sub_category, SUM(f.unique_visitors) AS total_visitors, ROUND(AVG(f.reach_pct), 2) AS avg_reach_pct
FROM workspace.tenetic_gold.fact_audience_monthly f
JOIN workspace.tenetic_gold.dim_property p ON f.property_id = p.property_id
WHERE f.date_key = (SELECT MAX(date_key) FROM workspace.tenetic_gold.dim_date)
GROUP BY p.sub_category
ORDER BY total_visitors DESC;
