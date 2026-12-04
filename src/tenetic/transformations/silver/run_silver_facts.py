from pathlib import Path
import runpy

SILVER_DIR = Path("/Workspace/Users/studyfor1505@gmail.com/TENETIC_Task1/src/tenetic/transformations/silver")


def run_all_silver_facts() -> None:
    for script_name in ["clean_audience.py", "clean_sessions.py"]:
        script_path = SILVER_DIR / script_name
        print(f"Running {script_path}...")
        runpy.run_path(str(script_path), run_name="__main__")
    print("Completed all Silver fact & session transformations.")


if __name__ == "__main__":
    run_all_silver_facts()