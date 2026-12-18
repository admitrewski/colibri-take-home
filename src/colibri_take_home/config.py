from pathlib import Path

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DoubleType,
)

# Project paths
PROJECT_ROOT = Path(__file__).resolve().parents[2]

RAW_DIR = PROJECT_ROOT / "data" / "raw"
OUTPUT_DIR = PROJECT_ROOT / "data" / "output"

BRONZE_DIR = OUTPUT_DIR / "bronze"
SILVER_DIR = OUTPUT_DIR / "silver"
QUARANTINE_DIR = OUTPUT_DIR / "quarantine"
GOLD_DIR = OUTPUT_DIR / "gold"

# Source files and their expected turbine IDs
SOURCE_FILES = {
    "data_group_1.csv": [1, 2, 3, 4, 5],
    "data_group_2.csv": [6, 7, 8, 9, 10],
    "data_group_3.csv": [11, 12, 13, 14, 15],
}

# Explicit source schema
SOURCE_SCHEMA = StructType([
    StructField("timestamp", StringType(), True),
    StructField("turbine_id", IntegerType(), True),
    StructField("wind_speed", DoubleType(), True),
    StructField("wind_direction", IntegerType(), True),
    StructField("power_output", DoubleType(), True),
])

# Expected columns
EXPECTED_COLUMNS = [
    "timestamp",
    "turbine_id",
    "wind_speed",
    "wind_direction",
    "power_output",
]