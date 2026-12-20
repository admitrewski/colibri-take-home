from pyspark.sql import functions as F


def clean_data(df):
    # Convert to timestamp without timezone (NTZ) to avoid timezone issues
    df = df.withColumn(
        "timestamp",
        F.to_timestamp_ntz(
            F.col("timestamp"),
            F.lit("yyyy-MM-dd HH:mm:ss")
        )
    )

    # Identify duplicate turbine readings
    duplicate_keys = (
        df.groupBy("timestamp", "turbine_id")
        .count()
        .filter(F.col("count") > 1)
        .select("timestamp", "turbine_id")
        .withColumn("is_duplicate", F.lit(True))
    )

    df = (
        df.join(duplicate_keys, ["timestamp", "turbine_id"], "left")
        .fillna({"is_duplicate": False})
    )

    # Identify invalid records
    invalid_conditions = (
        F.col("timestamp").isNull()
        | F.col("turbine_id").isNull()
        | ~F.col("turbine_id").between(1, 15)
        | F.col("wind_speed").isNull()
        | (F.col("wind_speed") < 0)
        | F.col("wind_direction").isNull()
        | ~F.col("wind_direction").between(0, 359)
        | F.col("power_output").isNull()
        | (F.col("power_output") < 0)
        | F.col("is_duplicate")
    )

    rejected_df = df.filter(invalid_conditions)
    clean_df = df.filter(~invalid_conditions).drop("is_duplicate")

    return clean_df, rejected_df
