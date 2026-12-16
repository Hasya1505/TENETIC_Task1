import sys
from pathlib import Path
from pyspark.sql import SparkSession

# Ensure src/ is on sys.path when executed as a Databricks Python script task
SRC_ROOT = Path(__file__).resolve().parents[2]
if str(SRC_ROOT) not in sys.path:
    sys.path.insert(0, str(SRC_ROOT))

from tenetic.transformations.platinum.build_platinum_tables import build_all_platinum_tables


def main() -> None:
    spark = SparkSession.builder.appName("Run-Tenetic-Platinum-Pipeline").getOrCreate()
    print("Starting Tenetic Platinum Layer build...")

    counts = build_all_platinum_tables(
        spark=spark,
        gold_schema="workspace.tenetic_gold",
        platinum_schema="workspace.tenetic_platinum",
    )

    print("Platinum Layer build completed:")
    for table_name, total_rows in counts.items():
        print(f"  - {table_name}: {total_rows:,} rows")


if __name__ == "__main__":
    main()
