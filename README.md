# TENETIC_Task1

# Tenetic Comscore Intelligence — Medallion Data Engineering & AI/BI Pipeline

An end-to-end Databricks Medallion (`Bronze → Silver → Gold`) data engineering pipeline and AI/BI Genie Space built on Unity Catalog (`workspace`) and Serverless compute.

## Architecture Overview
- **Bronze (`workspace.tenetic_bronze`):** Raw ingestion of 5 Comscore Intelligence datasets (`properties`, `geography`, `platforms`, `audience_monthly`, `panel_sessions`) with `_ingested_at` and `_source_file` audit lineage.
- **Silver (`workspace.tenetic_silver`):** Standardized schemas, multi-format date normalization (`try_to_date`), composite grain deduplication, foreign key integrity filtering, and automated data quality gates (`src/tenetic/quality/data_quality_checks.py`).
- **Gold (`workspace.tenetic_gold`):** Dimensional star schema (`dim_property`, `dim_geography`, `dim_platform`, `dim_date`), grain-locked monthly fact table (`fact_audience_monthly`), and pre-aggregated KPI table (`agg_property_kpis`) computing MoM growth, YoY growth, audience share %, and audience rank.
- **Governance & AI/BI Genie:** Unity Catalog table/column comments (`apply_uc_metadata.py`) paired with a curated Genie Space (`genie/`) enforcing non-additive `AVG(reach_pct)` and cross-platform double-counting guardrails.

## Repository Structure
- `config/schema_contracts.yml` — Source-to-Silver schema and primary/foreign key contracts
- `src/tenetic/ingestion/` — Raw CSV to Bronze Delta ingestion
- `src/tenetic/transformations/silver/` — Dimension, fact, and session cleaning pipelines
- `src/tenetic/quality/` — Fail-fast Silver data quality assertions
- `src/tenetic/transformations/gold/` — Star schema dimensions, fact table, and window-function KPIs
- `src/tenetic/governance/` — Unity Catalog metadata & business glossary comments
- `genie/instructions/` & `genie/benchmarks/` — Genie Space rules and ground-truth validation SQL
- `workflows/` — Exported Databricks multi-task job DAG definition

## Sample Genie Space Prompts
1. *"Show the top 5 digital properties by unique visitors in the latest month."*
2. *"Which properties had the highest Year-over-Year audience growth?"*
3. *"Compare total unique visitors and average reach percentage by sub-category."*
