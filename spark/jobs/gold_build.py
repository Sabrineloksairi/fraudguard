"""
GOLD — tables orientées métier, consommées par le SQL, le ML et les dashboards.

  gold/fraud_features   : 1 ligne / transaction + features comportementales (fenêtres Spark)
  gold/customer_profile : profil de référence par client (utilisé par le scoring temps réel)
  gold/cube_fraud       : cube OLAP (GROUP BY CUBE) date x canal x catégorie x ville
  gold/kpi_daily        : indicateurs de décision quotidiens

Usage : python gold_build.py [--replay] [--logic-version v2]
"""
import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from pyspark.sql import Window, functions as F  # noqa: E402

from common import get_spark, haversine_km, path, write_pg  # noqa: E402

# Paramètres de logique métier versionnés (changer -> rejouer, cf. Kappa)
LOGIC = {
    "v1": {"velocity_window_s": 3600, "night_hours": (23, 6)},
    "v2": {"velocity_window_s": 1800, "night_hours": (22, 6)},
}


def build_features(spark, silver, logic_version):
    cfg = LOGIC[logic_version]
    tx = spark.read.format("delta").load(path(silver, "transactions"))
    cust = spark.read.format("delta").load(path(silver, "customers")) \
        .select("customer_pid", "age_bracket", "segment", "home_lat", "home_lon",
                F.col("city").alias("customer_city"))
    mer = spark.read.format("delta").load(path(silver, "merchants")) \
        .select("merchant_id", "mcc_category", "risk_level", F.col("city").alias("merchant_city"))

    df = (tx.join(F.broadcast(cust), "customer_pid", "left")
            .join(F.broadcast(mer), "merchant_id", "left")
            .withColumn("ts_s", F.col("event_ts").cast("long")))

    w_card = Window.partitionBy("card_pid").orderBy("ts_s")
    w_vel = w_card.rangeBetween(-cfg["velocity_window_s"], 0)
    w_24h = w_card.rangeBetween(-86400, 0)
    w_hist = Window.partitionBy("customer_pid").orderBy("ts_s").rangeBetween(-30 * 86400, -1)
    w_dev = Window.partitionBy("customer_pid", "device_id").orderBy("ts_s")
    w_rank = Window.partitionBy("customer_pid").orderBy("ts_s")
    h0, h1 = cfg["night_hours"]

    feats = (df
        .withColumn("hour", F.hour("event_ts"))
        .withColumn("day_of_week", F.dayofweek("event_ts"))
        .withColumn("is_weekend", F.col("day_of_week").isin(1, 7).cast("int"))
        .withColumn("is_night", ((F.col("hour") >= h0) | (F.col("hour") < h1)).cast("int"))
        .withColumn("log_amount", F.log1p("amount"))
        .withColumn("is_foreign", (F.col("country") != "MA").cast("int"))
        .withColumn("distance_home_km", F.coalesce(
            haversine_km(F.col("lat"), F.col("lon"), F.col("home_lat"), F.col("home_lon")), F.lit(0.0)))
        .withColumn("tx_count_window", F.count("*").over(w_vel))
        .withColumn("amount_sum_24h", F.sum("amount").over(w_24h))
        .withColumn("cust_avg_amount_30d", F.avg("amount").over(w_hist))
        .withColumn("amount_ratio_avg", F.col("amount") / F.coalesce("cust_avg_amount_30d", "amount"))
        .withColumn("secs_since_last_tx",
                    F.coalesce(F.col("ts_s") - F.lag("ts_s").over(w_card), F.lit(30 * 86400)))
        .withColumn("cust_tx_rank", F.row_number().over(w_rank))
        .withColumn("is_new_device",
                    ((F.row_number().over(w_dev) == 1) & (F.col("cust_tx_rank") > 1)).cast("int"))
        .withColumn("logic_version", F.lit(logic_version))
        .withColumn("gold_ts", F.current_timestamp())
        .fillna({"mcc_category": "unknown", "risk_level": "unknown", "segment": "unknown",
                 "age_bracket": "unknown", "customer_city": "unknown"}))

    return feats.select(
        "transaction_id", "event_ts", "tx_date", "customer_pid", "card_pid", "merchant_id",
        "amount", "log_amount", "channel", "country", "mcc_category", "risk_level", "segment",
        "age_bracket", "customer_city", "hour", "day_of_week", "is_weekend", "is_night", "is_foreign",
        "distance_home_km", "tx_count_window", "amount_sum_24h", "amount_ratio_avg",
        "secs_since_last_tx", "is_new_device", "is_fraud", "fraud_scenario", "logic_version", "gold_ts")


def build_profile(feats):
    return (feats.groupBy("customer_pid").agg(
        F.count("*").alias("tx_count"),
        F.avg("amount").alias("avg_amount"),
        F.stddev("amount").alias("std_amount"),
        F.max("event_ts").alias("last_tx_ts"),
        F.first("customer_city", ignorenulls=True).alias("customer_city"),
        F.avg("is_foreign").alias("foreign_ratio"),
        F.sum("is_fraud").alias("known_frauds"))
        .withColumn("gold_ts", F.current_timestamp()))


CUBE_SQL = """
SELECT
  tx_date, channel, mcc_category, customer_city,
  GROUPING_ID(tx_date, channel, mcc_category, customer_city) AS grouping_level,
  COUNT(*)                         AS tx_count,
  ROUND(SUM(amount), 2)            AS total_amount,
  SUM(is_fraud)                    AS fraud_count,
  ROUND(SUM(CASE WHEN is_fraud = 1 THEN amount ELSE 0 END), 2) AS fraud_amount,
  ROUND(100.0 * SUM(is_fraud) / COUNT(*), 3)                   AS fraud_rate_pct,
  ROUND(AVG(amount), 2)            AS avg_amount
FROM features
GROUP BY CUBE(tx_date, channel, mcc_category, customer_city)
"""

KPI_SQL = """
SELECT
  tx_date,
  COUNT(*)                                          AS tx_count,
  COUNT(DISTINCT customer_pid)                      AS active_customers,
  ROUND(SUM(amount), 2)                             AS total_amount,
  SUM(is_fraud)                                     AS fraud_count,
  ROUND(100.0 * SUM(is_fraud) / COUNT(*), 3)        AS fraud_rate_pct,
  ROUND(SUM(CASE WHEN is_fraud = 1 THEN amount ELSE 0 END), 2) AS fraud_amount,
  ROUND(AVG(CASE WHEN is_foreign = 1 THEN 1.0 ELSE 0 END) * 100, 2) AS foreign_tx_pct,
  ROUND(AVG(CASE WHEN channel = 'ECOM' THEN 1.0 ELSE 0 END) * 100, 2) AS ecom_tx_pct
FROM features
GROUP BY tx_date
ORDER BY tx_date
"""

SCENARIO_SQL = """
SELECT fraud_scenario, channel, COUNT(*) AS tx_count, ROUND(SUM(amount), 2) AS amount,
       ROUND(AVG(distance_home_km), 1) AS avg_distance_km, ROUND(AVG(tx_count_window), 2) AS avg_velocity
FROM features WHERE is_fraud = 1
GROUP BY fraud_scenario, channel
"""


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--replay", action="store_true")
    ap.add_argument("--logic-version", default=os.getenv("LOGIC_VERSION", "v1"), choices=list(LOGIC))
    a = ap.parse_args()
    silver = "silver_replay" if a.replay else "silver"

    spark = get_spark("fg-gold")
    feats = build_features(spark, silver, a.logic_version)
    feats.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
        .partitionBy("tx_date").save(path("gold", "fraud_features"))
    feats = spark.read.format("delta").load(path("gold", "fraud_features"))
    feats.createOrReplaceTempView("features")

    build_profile(feats).write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
        .save(path("gold", "customer_profile"))

    cube = spark.sql(CUBE_SQL)
    cube.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(path("gold", "cube_fraud"))
    kpi = spark.sql(KPI_SQL)
    kpi.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(path("gold", "kpi_daily"))
    scen = spark.sql(SCENARIO_SQL)
    scen.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(path("gold", "fraud_scenarios"))

    # Couche de service (Postgres) pour Superset / Grafana
    write_pg(spark.read.format("delta").load(path("gold", "cube_fraud")), "gold.cube_fraud")
    write_pg(spark.read.format("delta").load(path("gold", "kpi_daily")), "gold.kpi_daily")
    write_pg(spark.read.format("delta").load(path("gold", "fraud_scenarios")), "gold.fraud_scenarios")

    n = feats.count()
    print(f"Gold OK — {n} transactions, logique {a.logic_version}")
