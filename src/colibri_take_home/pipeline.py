from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from colibri_take_home.ingestion import ingest_data
from colibri_take_home.cleaning import clean_data
from colibri_take_home.aggregations import (
    calculate_daily_statistics,
    identify_anomalies,
)

from colibri_take_home.config import (
    SILVER_DIR,
    QUARANTINE_DIR,
    GOLD_DIR,
)

def main():

    spark = (
        SparkSession.builder
        .appName("ColibriWindTurbinePipeline")
        .master("local[*]")
        .getOrCreate()
    )

    try:
        # Bronze ingestion
        bronze_df = ingest_data(spark)

        # Silver cleaning
        silver_df, rejected_df = clean_data(bronze_df)

        silver_df.write.mode("overwrite").parquet(str(SILVER_DIR))
        rejected_df.write.mode("overwrite").parquet(str(QUARANTINE_DIR))

        # Gold: calculate statistics and identify anomalies
        stats_df = calculate_daily_statistics(silver_df)
        anomalies_df = identify_anomalies(stats_df)

        stats_df.write.mode("overwrite").parquet(
            str(GOLD_DIR / "daily_statistics")
        )
        anomalies_df.write.mode("overwrite").parquet(
            str(GOLD_DIR / "anomalies")
        )

    finally:
        spark.stop()


if __name__ == "__main__":
    main()