"""
TEMPS RÉEL — Kafka -> métriques par minute + alertes de fraude -> Postgres -> Grafana.

Micro-lots de 5 s. Chaque transaction live est enrichie avec le profil client (Gold)
et reçoit un score de risque à base de règles explicables :
  montant >> moyenne du client, transaction lointaine à l'étranger, gros achat
  e-commerce nocturne, rafale de paiements sur une même carte (card testing).
Le modèle MLlib (batch) reste la référence ; ce scoring sert d'alerte à faible latence.
"""
import os
import sys
from datetime import datetime

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import psycopg2  # noqa: E402
from delta.tables import DeltaTable  # noqa: E402
from psycopg2.extras import execute_values  # noqa: E402
from pyspark.sql import Window, functions as F  # noqa: E402

from common import KAFKA, TX_SCHEMA, checkpoint, get_spark, haversine_km, path, pseudonymize_col  # noqa: E402

PG = dict(host=os.getenv("SERVING_HOST", "postgres"), dbname="serving", user="etl_writer",
          password=os.getenv("ETL_WRITER_PASSWORD", "etl_writer_pwd"))
ALERT_THRESHOLD = 0.5


def load_profiles(spark):
    p, c = path("gold", "customer_profile"), path("silver", "customers")
    if not (DeltaTable.isDeltaTable(spark, p) and DeltaTable.isDeltaTable(spark, c)):
        return None
    return (spark.read.format("delta").load(p).select("customer_pid", "avg_amount")
            .join(spark.read.format("delta").load(c).select("customer_pid", "home_lat", "home_lon"),
                  "customer_pid", "left"))


def process(batch, batch_id):
    if batch.isEmpty():
        return
    spark = batch.sparkSession
    tx = (batch.select(F.from_json(F.col("value").cast("string"), TX_SCHEMA).alias("j"))
          .select("j.*").filter("transaction_id IS NOT NULL AND amount > 0")
          .withColumn("event_ts", F.to_timestamp("event_ts"))
          .withColumn("customer_pid", pseudonymize_col("customer_id"))
          .withColumn("latency_s", F.unix_timestamp(F.current_timestamp()) - F.unix_timestamp("event_ts")))

    prof = load_profiles(spark)
    if prof is not None:
        tx = tx.join(F.broadcast(prof), "customer_pid", "left")
    else:
        tx = tx.withColumn("avg_amount", F.lit(None).cast("double")) \
               .withColumn("home_lat", F.lit(None).cast("double")).withColumn("home_lon", F.lit(None).cast("double"))

    burst = F.count("*").over(Window.partitionBy("card_id"))
    dist = haversine_km(F.col("lat"), F.col("lon"), F.col("home_lat"), F.col("home_lon"))
    r_amount = (F.col("amount") > 5 * F.coalesce("avg_amount", F.lit(1e12)))
    r_far = (F.col("country") != "MA") & (F.coalesce(dist, F.lit(0)) > 500)
    r_night = (F.col("channel") == "ECOM") & (F.col("amount") > 3000) & \
              ((F.hour("event_ts") >= 23) | (F.hour("event_ts") < 6))
    r_burst = burst >= 4
    scored = (tx.withColumn("burst", burst)
              .withColumn("risk_score", F.least(F.lit(1.0),
                          r_amount.cast("double") * 0.35 + r_far.cast("double") * 0.3 +
                          r_night.cast("double") * 0.3 + r_burst.cast("double") * 0.4))
              .withColumn("reasons", F.concat_ws(",",
                          F.when(r_amount, F.lit("montant_anormal")), F.when(r_far, F.lit("etranger_lointain")),
                          F.when(r_night, F.lit("ecom_nocturne")), F.when(r_burst, F.lit("rafale_carte"))))
              .cache())

    metrics = (scored.groupBy(F.window("event_ts", "1 minute").alias("w"))
               .agg(F.count("*").alias("n"), F.sum("amount").alias("amt"),
                    F.sum((F.col("risk_score") >= ALERT_THRESHOLD).cast("int")).alias("alerts"),
                    F.sum("is_fraud").alias("fraud"), F.avg("latency_s").alias("lat"))
               .select(F.col("w.start").alias("ws"), F.col("w.end").alias("we"), "n", "amt", "alerts",
                       "fraud", "lat").collect())
    alerts = (scored.filter(F.col("risk_score") >= ALERT_THRESHOLD)
              .select("transaction_id", "event_ts", "customer_pid", "merchant_id", "amount", "channel",
                      "country", "risk_score", "reasons").collect())
    scored.unpersist()

    with psycopg2.connect(**PG) as conn, conn.cursor() as cur:
        execute_values(cur, """
            INSERT INTO monitoring.realtime_metrics
              (window_start, window_end, tx_count, total_amount, avg_amount, alert_count, labeled_fraud,
               avg_latency_s, updated_at)
            VALUES %s
            ON CONFLICT (window_start) DO UPDATE SET
              tx_count      = monitoring.realtime_metrics.tx_count + EXCLUDED.tx_count,
              total_amount  = monitoring.realtime_metrics.total_amount + EXCLUDED.total_amount,
              avg_amount    = (monitoring.realtime_metrics.total_amount + EXCLUDED.total_amount)
                              / NULLIF(monitoring.realtime_metrics.tx_count + EXCLUDED.tx_count, 0),
              alert_count   = monitoring.realtime_metrics.alert_count + EXCLUDED.alert_count,
              labeled_fraud = monitoring.realtime_metrics.labeled_fraud + EXCLUDED.labeled_fraud,
              avg_latency_s = EXCLUDED.avg_latency_s,
              updated_at    = now()""",
            [(m.ws, m.we, m.n, m.amt, m.amt / m.n, m.alerts, m.fraud or 0, m.lat, datetime.utcnow())
             for m in metrics])
        if alerts:
            execute_values(cur, """INSERT INTO monitoring.realtime_alerts
                (transaction_id, event_ts, customer_pid, merchant_id, amount, channel, country, risk_score, reasons)
                VALUES %s""", [tuple(a) for a in alerts])
    print(f"[realtime] batch {batch_id}: {sum(m.n for m in metrics)} tx, {len(alerts)} alertes")


if __name__ == "__main__":
    spark = get_spark("fg-realtime")
    src = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", KAFKA)
           .option("subscribe", "transactions")
           .option("startingOffsets", "latest")     # seulement le live, pas l'historique
           .option("failOnDataLoss", "false").load())
    (src.writeStream.foreachBatch(process)
        .option("checkpointLocation", checkpoint("realtime_monitor"))
        .trigger(processingTime="5 seconds").start()
        .awaitTermination())
