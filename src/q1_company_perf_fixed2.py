import sys
from functools import reduce
from pyspark.ml.feature import Bucketizer
from pyspark.sql import functions as F
from common import *

# usage: python src\q1_company_perf_fixed.py 2025-01 ...   (no args = all months)
MONTHS = sys.argv[1:] or None
TAG = "q1_fixed2_" + (f"{len(MONTHS)}mo" if MONTHS else "all")
N_BUCKETS = 1000

spark = get_spark(TAG)

def prepared():
    df = read_service(spark, "fhvhv", HVFHV_COLS, months=MONTHS)
    return (df.where((F.col("trip_time") > 0) & (F.col("driver_pay") >= 0))
              .withColumn("pay_per_min", F.col("driver_pay") / (F.col("trip_time") / 60.0))
              .withColumn("hour", F.hour("pickup_datetime")))

def boundaries(df):
    """One parallel pass: N_BUCKETS+1 quantile boundaries of pay_per_min per license."""
    levels = [i / N_BUCKETS for i in range(N_BUCKETS + 1)]
    rows = (df.groupBy("hvfhs_license_num")
              .agg(F.percentile_approx("pay_per_min", levels, 10000).alias("q"))
              .collect())
    return {r["hvfhs_license_num"]: r["q"] for r in rows if r["hvfhs_license_num"]}

def with_pctile(df_lic, q):
    u, lev = [], []                      # drop tied boundaries, keep first level
    for i, v in enumerate(q):
        if not u or v > u[-1]:
            u.append(v); lev.append(i / N_BUCKETS)
    mids = [(lev[j] + (lev[j + 1] if j + 1 < len(lev) else 1.0)) / 2
            for j in range(len(u))]
    splits = [float("-inf")] + u[1:] + [float("inf")]
    b = Bucketizer(splits=splits, inputCol="pay_per_min", outputCol="bkt").transform(df_lic)
    lookup = F.array(*[F.lit(m) for m in mids])
    return (b.withColumn("pay_pctile", F.element_at(lookup, F.col("bkt").cast("int") + 1))
             .drop("bkt"))

def build():
    df = prepared()
    parts = [with_pctile(df.where(F.col("hvfhs_license_num") == lic), q)
             for lic, q in boundaries(df).items()]
    ranked = reduce(lambda a, b: a.unionByName(b), parts)
    return (ranked.groupBy("hvfhs_license_num", "hour")
                  .agg(F.count("*").alias("trips"),
                       F.avg("pay_pctile").alias("avg_pay_pctile"),
                       F.avg("pay_per_min").alias("avg_pay_per_min"),
                       F.avg(F.try_divide(F.col("tips"), F.col("base_passenger_fare")))
                        .alias("avg_tip_rate")))

def run():
    build().write.mode("overwrite").parquet(f"{OUT}/{TAG}")

run_baseline(TAG, run, build, hold_s=300, trials=3)
