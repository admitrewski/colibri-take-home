# Colibri – Wind Turbine Data Pipeline

## Overview

This project processes wind turbine data for a renewable energy company operating 15 turbines.

It uses Python, PySpark and Delta Lake to read and clean the incoming data, calculate daily power output statistics for each turbine, and identify potential anomalies.

The pipeline is split into three stages: Bronze, Silver and Gold.

## Input Data

The input data consists of three CSV files stored in `data/raw/`:

- `data_group_1.csv`: Turbines 1–5
- `data_group_2.csv`: Turbines 6–10
- `data_group_3.csv`: Turbines 11–15

Each file contains the following columns:

| Column | Description |
|---|---|
| `timestamp` | Date and time of the reading |
| `turbine_id` | Turbine identifier |
| `wind_speed` | Recorded wind speed |
| `wind_direction` | Wind direction in degrees |
| `power_output` | Generated power in MW |

The CSVs are assumed to be updated daily with another 24 hours of readings. They therefore contain accumulated data rather than just the latest day's readings.

## How the Pipeline Works

### 1. Bronze – Ingestion

The three CSV files are read using an explicitly defined schema and combined into a single Spark DataFrame.

The original source filename is retained in a `source_file` column so that readings can be traced back to their input file.

The combined data is saved in Delta format in the Bronze layer. The Bronze data is overwritten on each run to reflect the current CSV contents.

### 2. Silver – Cleaning

The cleaning stage prepares the data for analysis. It:
- Converts the timestamp into a Spark timestamp without timezone information (to avoid errors due to daylight saving time).
- Checks for missing timestamps, turbine IDs and measurement values.
- Rejects turbine IDs outside the expected range of 1–15.
- Rejects negative wind speeds and power outputs.
- Checks that wind direction is between 0 and 359 degrees.
- Identifies duplicate readings using `timestamp` and `turbine_id`.

Valid records are saved to the Silver Delta table. Invalid records are written to a separate quarantine table.

Silver uses a Delta MERGE operation to insert new readings and update existing ones. The combination of timestamp and turbine ID is used to identify a reading.

### 3. Gold – Statistics and Anomalies

The Gold stage calculates daily statistics for each turbine:

- Minimum power output
- Maximum power output
- Average power output
- Number of readings
- Standard deviation of power output

A day is marked as complete when 24 readings are available (column `is_complete_day`).

#### Anomaly detection

Anomalies are identified by comparing a turbine's daily average power output against its previous seven calendar days.

The pipeline calculates a rolling mean and standard deviation for each turbine. A daily average is flagged when it falls outside two standard deviations from the baseline mean.

The calculation uses:

- Lower bound = Mean − (2 × Standard deviation)
- Upper bound = Mean + (2 × Standard deviation)

This is intended to highlight unusual changes in power output for further investigation.

## Processing Approach

Since the CSV files contain accumulated data, reading and recalculating the entire dataset every day would become increasingly expensive.

To keep the implementation simple, the pipeline uses two approaches:

- **First run:** Processes the full Silver dataset to populate the Gold tables.
- **Following runs:** Processes only the latest eight calendar days.

The eight-day window includes the latest day and the seven preceding days needed for its anomaly baseline.

The Gold tables are stored in Delta format:

| Table | Description |
|---|---|
| `daily_statistics_latest` | Daily statistics from the most recent processing run |
| `anomalies_latest` | Anomalies from the most recent processing run |
| `daily_statistics_history` | Historical processing snapshots of daily statistics |
| `anomalies_history` | Historical processing snapshots of anomalies |

The latest tables are overwritten on each run. The history tables append the results of each run, with a `processed_at` timestamp to show when they were generated.

## Project Structure

```text
colibri-take-home/
├── data/
│   ├── raw/
│   │   ├── data_group_1.csv
│   │   ├── data_group_2.csv
│   │   └── data_group_3.csv
│   └── output/
│       ├── bronze/
│       ├── silver/
│       ├── quarantine/
│       └── gold/
├── notebooks/
│   └── 01_eda.ipynb
├── src/
│   └── colibri_take_home/
│       ├── __init__.py
│       ├── config.py
│       ├── ingestion.py
│       ├── cleaning.py
│       ├── aggregations.py
│       └── pipeline.py
├── tests/
├── pyproject.toml
└── README.md
```

## Setup and Running

The project requires Python 3.11 or later and uses `uv` to manage dependencies.

Install the dependencies:

```bash
uv sync
```

Place the three CSV files in `data/raw/`, then run the pipeline from the project root:

```bash
uv run python -m colibri_take_home.pipeline
```

The output Delta tables are written to `data/output/`.

## Running Tests

Run the test suite with:

```bash
uv run pytest
```

## Assumptions and Limitations

A few assumptions have been made for this implementation:

- Each turbine is expected to produce one reading per hour.
- Each turbine always belongs to the same input CSV.
- The CSV files contain accumulated monthly data, with new readings added daily.
- Missing readings are not imputed. Instead, the number of available readings is recorded, and days with fewer than 24 readings are marked as incomplete.
- Historical readings are assumed not to change after ingestion. Silver can update existing records, but the current eight-day Gold window will not recalculate statistics for older dates if historical readings are corrected.
- The anomaly calculation uses whatever previous readings are available within the seven-calendar-day window. It does not currently require all seven days to be present.
- The pipeline runs in batch mode rather than using Spark Structured Streaming.

## Possible Next Steps

For a larger production dataset, I would look at making the Gold processing fully incremental.

The pipeline could track which records were inserted or updated during the Silver MERGE, then recalculate statistics only for the affected turbine-days. Anomaly detection would need to be rerun for those dates and the following seven days, since a change to one day's statistics can affect subsequent baselines.

Partitioning the Delta tables by date would also be worth considering as the dataset grows.