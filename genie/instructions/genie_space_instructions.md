# Tenetic Comscore Intelligence — Genie Space Instructions

## 1. Table Routing & Grain Rules
- **Pre-Computed KPIs & Rankings (`workspace.tenetic_gold.agg_property_kpis`):**
  - Always query `agg_property_kpis` when users ask for **property rankings** (`audience_rank`), **market/audience share** (`audience_share_pct`), **Month-over-Month growth** (`mom_audience_growth_pct`), or **Year-over-Year growth** (`yoy_audience_growth_pct`).
- **Base Monthly Fact (`workspace.tenetic_gold.fact_audience_monthly`):**
  - Use `fact_audience_monthly` joined with `dim_property`, `dim_geography`, `dim_platform`, and `dim_date` for custom multi-dimensional slicing across regions, categories, and device platforms.
- **Dimension Tables:**
  - `dim_property`: Resolve brand/site names (`property_name`) and industry verticals (`sub_category`).
  - `dim_geography`: Resolve country and regional market filters (`geo_id`, `country`, `region`).
  - `dim_platform`: Resolve device/platform filters (`platform_id`, `platform_name`).
  - `dim_date`: Resolve calendar periods (`date_key`, `year`, `quarter`, `year_quarter`, `month_name`, `year_month`).

## 2. Metric & Aggregation Guardrails
- **Unique Visitors & Total Visits (Additive Across Non-Overlapping Slices):**
  - Always use the full-scale columns `unique_visitors` and `total_visits` (exact counts) by default rather than `unique_visitors_000s` or `total_visits_000s`, unless the user explicitly asks for figures "in thousands".
- **Reach Percentage (`reach_pct` — Strictly Non-Additive):**
  - **NEVER** apply `SUM(reach_pct)` across months, geographies, categories, or platforms.
  - Always compute `ROUND(AVG(reach_pct), 2)` when aggregating reach across multiple rows.
- **Visits per Visitor (`visits_per_visitor`):**
  - Compute weighted engagement as `ROUND(SUM(total_visits) / NULLIF(SUM(unique_visitors), 0), 2)` rather than averaging pre-computed ratios across different slices.

## 3. Cross-Platform & Geographic Double-Counting Guardrails
- **Default Platform Filter:**
  - Digital audience metrics across Desktop, Mobile, and Total Digital overlap. When a user asks for "overall", "total", or "cross-platform" audience without specifying a device, filter `dim_platform` to the combined/total platform record (e.g., `platform_id = 'ALL'` or `platform_name ILIKE '%total%'` — verify exact value in `dim_platform`) instead of summing all platforms together.
  - Only break down by individual platforms (`Desktop`, `Mobile`, etc.) when the user explicitly asks for a device/platform comparison.
- **Default Geography Filter:**
  - If national/global summary rows exist in `dim_geography`, avoid summing sub-regions together with national totals; filter to the requested `geo_id` or `country`.

## 4. Time Period & Null Handling
- **Default Time Window:**
  - When a user omits a date, month, quarter, or year, default to the latest available month: `date_key = (SELECT MAX(date_key) FROM workspace.tenetic_gold.dim_date)`.
- **Growth Trend Nulls:**
  - Exclude `NULL` values (`WHERE mom_audience_growth_pct IS NOT NULL` or `WHERE yoy_audience_growth_pct IS NOT NULL`) when ranking properties by highest or lowest growth rates so baseline months without prior history do not sort to the top.

## 5. Business Synonyms & Output Formatting
- **Domain Synonyms:**
  - "Site", "brand", "publisher", "domain", or "app" → `dim_property.property_name`
  - "Vertical", "industry", "sector", or "category" → `dim_property.sub_category`
  - "Traffic" or "sessions" → `total_visits`
  - "Users", "audience", or "reach count" → `unique_visitors`
- **Formatting:**
  - Round all percentages (`reach_pct`, `audience_share_pct`, `mom_audience_growth_pct`, `yoy_audience_growth_pct`) to **2 decimal places**.
  - Default to `LIMIT 10` for "top properties" or leaderboard queries unless the user specifies another count (e.g., "top 5").
