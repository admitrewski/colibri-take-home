from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable


def upsert_delta_table(spark, df, table_path, merge_condition):
    # Create the Delta table if it doesn't exist, otherwise perform an upsert
    if not DeltaTable.isDeltaTable(spark, str(table_path)):
        (
            df.write
            .format("delta")
            .mode("overwrite")
            .save(str(table_path))
        )
    else:
        delta_table = DeltaTable.forPath(spark, str(table_path))

        (
            delta_table.alias("target")
            .merge(
                df.alias("source"),
                merge_condition
            )
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )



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
            .withColumn(
            "is_complete_day",
            F.col("reading_count") == 24
        )
    )


def identify_anomalies(stats_df):
    # Use the previous 7 days to calculate the mean and standard deviation for each turbine

    # Convert dates to day numbers so the window uses calendar days
    stats_df = stats_df.withColumn(
        "day_number",
        F.datediff(F.col("date"), F.lit("2022-01-01"))
    )

    # Previous seven calendar days, for each turbine
    rolling_window = (
        Window
        .partitionBy("turbine_id")
        .orderBy("day_number")
        .rangeBetween(-7, -1)
    )

    baseline_df = (
        stats_df
        .withColumn(
            "baseline_mean",
            F.avg("avg_power_output").over(rolling_window)
        )
        .withColumn(
            "baseline_stddev",
            F.stddev("avg_power_output").over(rolling_window)
        )
        .withColumn(
            "baseline_day_count",
            F.count("avg_power_output").over(rolling_window)
        )
        .withColumn(
            "lower_bound",
            F.col("baseline_mean") - 2 * F.col("baseline_stddev")
        )
        .withColumn(
            "upper_bound",
            F.col("baseline_mean") + 2 * F.col("baseline_stddev")
        )
    )

    anomaly_df = (
        baseline_df
        .filter(
            (F.col("avg_power_output") < F.col("lower_bound"))
            | (F.col("avg_power_output") > F.col("upper_bound"))
        )
        .drop("day_number")
    )

    return anomaly_df
