"""
BRONZE — Kafka -> Delta, sans transformation ni perte.
Chaque message est conservé brut (value en string) avec ses métadonnées Kafka,
l'horodatage d'ingestion et la source.

Usage :
  python bronze_ingest.py                       # flux continu (service spark-bronze)
  python bronze_ingest.py --replay              # Kappa : rejoue tout le journal Kafka
                                                #  vers bronze_replay/ (nouveau checkpoint)
"""
import argparse
import sys
import os

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from common import KAFKA, checkpoint, get_spark, path  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

TOPICS = {
    "transactions": "transactions",
    "customers_cdc": "cdc.public.customers",
    "merchants_cdc": "cdc.public.merchants",
}


def start(spark, name, topic, replay=False):
    suffix = "_replay" if replay else ""
    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", KAFKA)
           .option("subscribe", topic)
           .option("startingOffsets", "earliest")
           .option("failOnDataLoss", "false")
           .option("maxOffsetsPerTrigger", 200000)
           .load())
    bronze = raw.select(
        F.col("key").cast("string").alias("kafka_key"),
        F.col("value").cast("string").alias("raw_value"),
        "topic", "partition", "offset",
        F.col("timestamp").alias("kafka_ts"),
        F.current_timestamp().alias("ingestion_ts"),
        F.lit(f"kafka://{topic}").alias("source"),
        F.to_date("timestamp").alias("ingestion_date"),
    )
    writer = (bronze.writeStream.format("delta")
              .option("checkpointLocation", checkpoint(f"bronze_{name}{suffix}"))
              .partitionBy("ingestion_date")
              .outputMode("append"))
    if replay:
        writer = writer.trigger(availableNow=True)
    else:
        writer = writer.trigger(processingTime="10 seconds")
    return writer.start(path("bronze" + suffix, name))


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--replay", action="store_true")
    args = ap.parse_args()
    spark = get_spark("fg-bronze" + ("-replay" if args.replay else ""))
    queries = []
    for name, topic in TOPICS.items():
        while True:
            try:
                queries.append(start(spark, name, topic, args.replay)); break
            except Exception as e:  # topic CDC pas encore créé
                print(f"{topic} indisponible ({str(e)[:80]}), nouvel essai dans 15s")
                import time; time.sleep(15)
    print(f"Bronze démarré ({len(queries)} flux)")
    if args.replay:
        for q in queries:
            q.awaitTermination()
        print("Rejeu terminé")
    else:
        spark.streams.awaitAnyTermination()
