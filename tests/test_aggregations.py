from datetime import datetime

from colibri_take_home.aggregations import (
    calculate_daily_statistics,
    identify_anomalies,
)



def test_calculate_daily_statistics(spark):
    data = [
        ("2022-03-01 00:00:00", 1, 2.0),
        ("2022-03-01 01:00:00", 1, 4.0),
        ("2022-03-01 02:00:00", 1, 6.0),
    ]

    df = spark.createDataFrame(
        data,
        ["timestamp", "turbine_id", "power_output"]
    )

    result = calculate_daily_statistics(df).first()

    assert result["min_power_output"] == 2.0
    assert result["max_power_output"] == 6.0
    assert result["avg_power_output"] == 4.0
    assert result["reading_count"] == 3
    assert result["is_complete_day"] is False


def test_identify_anomalies(spark):
    # 7 days normal outputs, followed by an unusually high output
    data = []

    daily_outputs = [10.0, 12.0, 11.0, 9.0, 10.5, 11.5, 10.0]

    for day, output in enumerate(daily_outputs, start=1):
        data.append(
            (datetime(2022, 3, day), 1, output)
        )

    data.append(
        (datetime(2022, 3, 8), 1, 20.0)
    )

    df = spark.createDataFrame(
        data,
        ["timestamp", "turbine_id", "power_output"]
    )

    stats_df = calculate_daily_statistics(df)
    anomalies_df = identify_anomalies(stats_df)

    assert anomalies_df.count() == 1
    assert anomalies_df.first()["date"] == datetime(2022, 3, 8).date()
