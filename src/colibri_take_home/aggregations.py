
from pyspark.sql import functions as F


def calculate_daily_statistics(df):
    return (
        df.groupBy(
            F.to_date("timestamp").alias("date"),
            "turbine_id"
        )
        .agg(
            F.min("power_output").alias("min_power_output"),
            F.max("power_output").alias("max_power_output"),
            F.avg("power_output").alias("avg_power_output"),
            F.count("power_output").alias("reading_count"),
            F.stddev("power_output").alias("stddev_power_output"),
        )
    )


def identify_anomalies(stats_df):
    # Use only complete days (24 readings) for baseline calculations
    complete_days = stats_df.filter(
        F.col("reading_count") == 24
    )

    daily_baseline = (
        complete_days.groupBy("date")
        .agg(
            F.avg("avg_power_output").alias("farm_mean"),
            F.stddev("avg_power_output").alias("farm_stddev"),
        )
    )

    return (
        complete_days.join(daily_baseline, on="date")
        .withColumn(
            "lower_bound",
            F.col("farm_mean") - 2 * F.col("farm_stddev")
        )
        .withColumn(
            "upper_bound",
            F.col("farm_mean") + 2 * F.col("farm_stddev")
        )
        .filter(
            (F.col("avg_power_output") < F.col("lower_bound"))
            | (F.col("avg_power_output") > F.col("upper_bound"))
        )
    )
