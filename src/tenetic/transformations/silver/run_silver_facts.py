import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[3]))
from tenetic.transformations.silver.clean_audience import clean_audience_monthly
from tenetic.transformations.silver.clean_sessions import clean_panel_sessions


def run_all_silver_facts() -> None:
    print("Starting Silver fact & session transformations...")
    clean_audience_monthly()
    clean_panel_sessions()
    print("Completed all Silver fact & session transformations.")


if __name__ == "__main__":
    run_all_silver_facts()
