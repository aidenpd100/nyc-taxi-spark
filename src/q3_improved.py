import sys
from pyspark.sql import functions as F, Window

from common import *

MONTHS = sys.argv[1:] or None
TAG = "q3_" + (f"{len(MONTHS)}mo" if MONTHS else "all") + "_improved"
WEATHER = "data/weather/central_park_daily.parquet"

spark = get_spark(TAG)

# Spark configuration
# spark.conf.set("spark.sql.autoBroadcastJoinThreshold", -1)
# spark.conf.set("spark.sql.adaptive.autoBroadcastJoinThreshold", -1)
# spark.conf.set("spark.sql.join.preferSortMergeJoin", "true")

# Shuffle partition optimization
# spark.conf.set("spark.sql.shuffle.partitions", "128")
# spark.conf.set("spark.sql.adaptive.enabled", "true")
# spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")


def prep_yellow():
    d = read_service(spark, "yellow", YELLOW_COLS, months=MONTHS)

    return d.select(
        F.lit("yellow").alias("service"),
        F.col("tpep_pickup_datetime").alias("pickup"),
        "PULocationID",
        "DOLocationID",
    )


def prep_fhvhv():
    d = read_service(spark, "fhvhv", HVFHV_COLS, months=MONTHS)

    return d.select(
        F.lit("fhvhv").alias("service"),
        F.col("pickup_datetime").alias("pickup"),
        "PULocationID",
        "DOLocationID",
    )


def prep_weather():
    daily = (
        spark.read.parquet(WEATHER)
        .select(
            F.to_date("date").alias("weather_date"),
            F.col("prcp_mm").cast("double").alias("prcp_mm"),
            F.col("snow_depth_cm").cast("double").alias(
                "snow_depth_cm"
            ),
        )
        .where(
            (F.col("weather_date") >= "2024-01-01")
            & (F.col("weather_date") < "2026-01-01")
        )
        .withColumn(
            "month",
            F.date_trunc("month", "weather_date"),
        )
    )

    monthly = (
        daily.groupBy("month")
        .agg(
            F.sum("prcp_mm").alias("monthly_precip_mm"),
            F.max("snow_depth_cm").alias(
                "monthly_max_snow_depth_cm"
            ),
        )
    )

    weather_window = Window.orderBy("month")

    return (
        monthly.withColumn(
            "previous_monthly_precip_mm",
            F.lag("monthly_precip_mm").over(weather_window),
        )
        .withColumn(
            "previous_monthly_max_snow_depth_cm",
            F.lag("monthly_max_snow_depth_cm").over(weather_window),
        )
        .withColumn(
            "precip_change_mm",
            F.col("monthly_precip_mm")
            - F.col("previous_monthly_precip_mm"),
        )
        .withColumn(
            "snow_depth_change_cm",
            F.col("monthly_max_snow_depth_cm")
            - F.col("previous_monthly_max_snow_depth_cm"),
        )
    )


def build():
    trips = prep_yellow().unionByName(prep_fhvhv())

    trips = (
        trips.where(
            F.col("pickup").isNotNull()
            & F.col("PULocationID").isNotNull()
            & F.col("DOLocationID").isNotNull()
        )
        .where(
            (F.col("pickup") >= "2024-01-01")
            & (F.col("pickup") < "2026-01-01")
        )
        .withColumn(
            "month",
            F.date_trunc("month", "pickup"),
        )
    )

    # Aggregate trips into monthly origin-destination flows
    monthly_flows = (
        trips.groupBy(
            "service",
            "month",
            "PULocationID",
            "DOLocationID",
        )
        .agg(F.count("*").alias("trips"))
    )

    # Partition by individual origin-destination flow
    flow_window = (
        Window.partitionBy(
            "service",
            "PULocationID",
            "DOLocationID",
        )
        .orderBy("month")
    )

    # Calculate changes before joining weather
    with_changes = (
        monthly_flows.withColumn(
            "previous_month_trips",
            F.lag("trips").over(flow_window),
        )
        .withColumn(
            "trip_change",
            F.col("trips") - F.col("previous_month_trips"),
        )
        .withColumn(
            "trip_pct_change",
            F.when(
                F.col("previous_month_trips") > 0,
                F.col("trip_change")
                / F.col("previous_month_trips")
                * 100.0,
            ),
        )
        # Separate positive, negative, and unchanged flows
        .withColumn(
            "direction",
            F.signum("trip_change"),
        )
    )

    # Combined gain and loss ranking window
    rank_window = (
        Window.partitionBy(
            "service",
            "month",
            "direction",
        )
        .orderBy(
            F.abs(F.col("trip_change")).desc_nulls_last(),
            "PULocationID",
            "DOLocationID",
        )
    )

    # Calculate both rankings using a single window
    ranked_flows = (
        with_changes.withColumn(
            "change_rank",
            F.row_number().over(rank_window),
        )
        .withColumn(
            "gain_rank",
            F.when(
                F.col("direction") > 0,
                F.col("change_rank"),
            ),
        )
        .withColumn(
            "loss_rank",
            F.when(
                F.col("direction") < 0,
                F.col("change_rank"),
            ),
        )
        .drop("direction", "change_rank")
    )

    # Broadcast the small weather table after all window operations
    return ranked_flows.join(
        F.broadcast(prep_weather()),
        "month",
        "left",
    )


def run():
    build().write.mode("overwrite").parquet(f"{OUT}/{TAG}")


run_baseline(TAG, run, build, hold_s=600, trials=3)