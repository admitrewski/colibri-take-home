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


def test_identify_anomalies(spark):
    # 14 normal turbines and one unusually high turbine
    data = [
        ("2022-03-01", turbine_id, 3.0, 24)
        for turbine_id in range(1, 15)
    ]
    data.append(("2022-03-01", 15, 10.0, 24))

    # Incomplete turbine should not be evaluated
    data.append(("2022-03-01", 16, 20.0, 12))

    stats_df = spark.createDataFrame(
        data,
        ["date", "turbine_id", "avg_power_output", "reading_count"]
    )

    result = identify_anomalies(stats_df)

    anomalies = [
        row["turbine_id"]
        for row in result.collect()
    ]

    assert anomalies == [15]
