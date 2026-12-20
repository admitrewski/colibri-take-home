from functools import reduce

from pyspark.sql import functions as F

from colibri_take_home.config import (
    RAW_DIR,
    BRONZE_DIR,
    SOURCE_FILES,
    SOURCE_SCHEMA,
)


def ingest_data(spark):
    dataframes = []

    for filename in SOURCE_FILES:
        df = (
            spark.read
            .option("header", True)
            .schema(SOURCE_SCHEMA)
            .csv(str(RAW_DIR / filename))
        )

        df = df.withColumn("source_file", F.lit(filename))

        dataframes.append(df)

    combined_df = reduce(
        lambda left, right: left.unionByName(right),
        dataframes
    )

    (
        combined_df
        .write
        .format("delta")
        .mode("overwrite")
        .save(str(BRONZE_DIR))
    )

    return combined_df