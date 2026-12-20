from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from delta import DeltaTable, configure_spark_with_delta_pip

from colibri_take_home.ingestion import ingest_data
from colibri_take_home.cleaning import clean_data
from colibri_take_home.aggregations import (
    upsert_delta_table,
    calculate_daily_statistics,
    identify_anomalies,
)

from colibri_take_home.config import (
    SILVER_DIR,
    QUARANTINE_DIR,
    GOLD_DIR,
)


def main():
    # Configure Spark session with Delta Lake support
    builder = (
        SparkSession.builder
        .appName("ColibriWindTurbinePipeline")
        .master("local[*]")
        .config(
            "spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension"
        )
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()

    try:
        # Bronze ingestion
        bronze_df = ingest_data(spark)

        # Silver cleaning
        silver_df, rejected_df = clean_data(bronze_df)

        # Upsert to Silver
        upsert_delta_table(
            spark,
            df = silver_df,
            table_path = SILVER_DIR,
            merge_condition = """
            target.timestamp = source.timestamp
            AND target.turbine_id = source.turbine_id
            """
        )
        # Append latest quarantined records
        (
            rejected_df
            .write
            .mode("append")
            .format("delta")
            .save(str(QUARANTINE_DIR))
        )

        # Gold: calculate statistics and identify anomalies

        # First re-read the Silver table to ensure we have the latest data
        silver_table_df = (
            spark.read
            .format("delta")
            .load(str(SILVER_DIR))
        )

        # Check whether the Gold statistics table already exists
        # - If it does, we only need to process the latest 8 days of data
        # - If it doesn't, we process the entire Silver dataset
        if DeltaTable.isDeltaTable(spark, str(GOLD_DIR / "daily_statistics_latest")):
            latest_date = silver_table_df.agg(
                F.max(F.to_date("timestamp"))
            ).first()[0]

            silver_table_df = silver_table_df.filter(
                F.to_date("timestamp") >= F.date_sub(
                    F.lit(latest_date), 7
                )
            )

        # Calculate daily statistics and identify anomalies
        stats_df = calculate_daily_statistics(
            silver_table_df
        )
        anomalies_df = identify_anomalies(stats_df)

        # Add time of processing to the tables
        processed_at = F.current_timestamp()

        stats_df = stats_df.withColumn(
            "processed_at",
            processed_at
        )
        anomalies_df = anomalies_df.withColumn(
            "processed_at",
            processed_at
        )

        # Save results to latest and history tables
        (
            stats_df
            .write
            .mode("overwrite")
            .format("delta")
            .save(str(GOLD_DIR / "daily_statistics_latest"))
        )        
        (
            anomalies_df
            .write
            .mode("overwrite")
            .format("delta")
            .save(str(GOLD_DIR / "anomalies_latest"))
        )
        (
            stats_df
            .write
            .mode("append")
            .format("delta")
            .save(str(GOLD_DIR / "daily_statistics_history"))
        )        
        (
            anomalies_df
            .write
            .mode("append")
            .format("delta")
            .save(str(GOLD_DIR / "anomalies_history"))
        )

    finally:
        spark.stop()


if __name__ == "__main__":
    main()