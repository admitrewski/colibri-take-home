
import pytest

from colibri_take_home.cleaning import clean_data


def test_clean_data(spark):
    data = [
        ("2022-03-01 00:00:00", 1, 10.0, 180, 3.0, "data_group_1.csv"),
        ("2022-03-01 01:00:00", 1, -5.0, 180, 3.0, "data_group_1.csv"),
    ]

    df = spark.createDataFrame(
        data,
        [
            "timestamp", "turbine_id", "wind_speed",
            "wind_direction", "power_output", "source_file"
        ]
    )

    clean_df, rejected_df = clean_data(df)

    assert clean_df.count() == 1
    assert rejected_df.count() == 1
