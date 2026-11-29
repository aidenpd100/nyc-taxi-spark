import sys
from pyspark.sql import functions as F
from common import *

a_path, b_path = sys.argv[1:3]
spark = get_spark("compare_q1")
a = spark.read.parquet(a_path).alias("a")
b = spark.read.parquet(b_path).alias("b")
j = a.join(b, ["hvfhs_license_num", "hour"])
print("rows:", a.count(), b.count(), "joined:", j.count())
j.select(
    F.max(F.abs(F.col("a.trips") - F.col("b.trips"))).alias("max_trips_diff"),
    F.max(F.abs(F.col("a.avg_pay_per_min") - F.col("b.avg_pay_per_min"))).alias("max_ppm_diff"),
    F.max(F.abs(F.col("a.avg_tip_rate") - F.col("b.avg_tip_rate"))).alias("max_tip_diff"),
    F.max(F.abs(F.col("a.avg_pay_pctile") - F.col("b.avg_pay_pctile"))).alias("max_pctile_diff"),
).show(truncate=False)