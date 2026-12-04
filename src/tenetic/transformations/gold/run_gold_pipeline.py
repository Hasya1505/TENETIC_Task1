from pathlib import Path
import runpy

GOLD_DIR = Path("/Workspace/Users/studyfor1505@gmail.com/TENETIC_Task1/src/tenetic/transformations/gold")

GOLD_SCRIPTS = [
    "dim_property.py",
    "dim_geography.py",
    "dim_platform.py",
    "dim_date.py",
    "fact_audience_monthly.py",
    "agg_property_kpis.py",
]


def run_all_gold() -> None:
    for script_name in GOLD_SCRIPTS:
        script_path = GOLD_DIR / script_name
        print(f"Running {script_path}...")
        runpy.run_path(str(script_path), run_name="__main__")
    print("Gold star schema & KPIs built successfully.")


if __name__ == "__main__":
    run_all_gold()