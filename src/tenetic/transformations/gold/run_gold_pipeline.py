import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[3]))

from tenetic.transformations.gold.dim_property import build_dim_property
from tenetic.transformations.gold.dim_geography import build_dim_geography
from tenetic.transformations.gold.dim_platform import build_dim_platform
from tenetic.transformations.gold.dim_date import build_dim_date
from tenetic.transformations.gold.fact_audience_monthly import build_fact_audience_monthly
from tenetic.transformations.gold.agg_property_kpis import build_agg_property_kpis


def run_all_gold() -> None:
    print("1/6 Building dim_property...")
    build_dim_property()
    print("2/6 Building dim_geography...")
    build_dim_geography()
    print("3/6 Building dim_platform...")
    build_dim_platform()
    print("4/6 Building dim_date...")
    build_dim_date()
    print("5/6 Building fact_audience_monthly...")
    build_fact_audience_monthly()
    print("6/6 Building agg_property_kpis...")
    build_agg_property_kpis()
    print("Gold star schema & KPIs built successfully.")


if __name__ == "__main__":
    run_all_gold()
