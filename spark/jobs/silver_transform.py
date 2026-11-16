"""
SILVER — Bronze -> données nettoyées, typées, dédupliquées, conformes RGPD.

Traitement incrémental (Structured Streaming, trigger availableNow) : le MÊME code
traite l'historique et le flux -> pas de duplication de logique (principe Kappa).

  transactions : parsing JSON, contrôles Great Expectations à l'entrée, quarantaine
                 des lignes invalides, déduplication + MERGE idempotent, pseudonymisation
  customers    : application du CDC Debezium (insert/update/delete) en SCD1, minimisation
  merchants    : application du CDC Debezium

Usage : python silver_transform.py [--replay]
"""
import argparse
import os
import shutil
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.getenv("PYTHONPATH", "/opt/fraudguard"))
from delta.tables import DeltaTable  # noqa: E402
from pyspark.sql import Window, functions as F  # noqa: E402

from common import (CUSTOMER_SCHEMA, LAKE, MERCHANT_SCHEMA, TX_SCHEMA, checkpoint,  # noqa: E402
                    get_spark, path, pseudonymize_col, write_pg)
from quality.expectations import run_transactions_suite, split_valid  # noqa: E402

BRONZE = "bronze"
SUFFIX = ""


def merge_or_create(spark, df, target, cond, partition=None, insert_only=True):
    if DeltaTable.isDeltaTable(spark, target):
        m = DeltaTable.forPath(spark, target).alias("t").merge(df.alias("s"), cond)
        m = m.whenNotMatchedInsertAll() if insert_only else m.whenMatchedUpdateAll().whenNotMatchedInsertAll()
        m.execute()
    else:
        w = df.write.format("delta").mode("overwrite")
        if partition:
            w = w.partitionBy(partition)
        w.save(target)


# ------------------------------------------------------------------ TRANSACTIONS
def process_transactions(batch, batch_id):
    spark = batch.sparkSession
    if batch.isEmpty():
        return
    parsed = (batch.select(F.from_json("raw_value", TX_SCHEMA).alias("j"), "ingestion_ts",
                           "partition", "offset")
              .select("j.*", "ingestion_ts", F.col("partition").alias("bronze_partition"),
                      F.col("offset").alias("bronze_offset"))
              .withColumn("event_ts", F.to_timestamp("event_ts")))

    ok, results = run_transactions_suite(parsed, f"{LAKE}/../quality")
    try:
        write_pg(spark.createDataFrame(results), "monitoring.dq_results", mode="append")
    except Exception as e:  # le monitoring ne doit pas bloquer le pipeline
        print("dq_results non exporté :", str(e)[:120])
    if not ok:
        raise ValueError(f"Great Expectations : attente critique en échec (batch {batch_id})")

    valid, invalid = split_valid(parsed)
    if not invalid.isEmpty():
        (invalid.withColumn("quarantined_at", F.current_timestamp())
         .write.format("delta").mode("append").option("mergeSchema", "true")
         .save(path("silver" + SUFFIX, "quarantine_transactions")))

    clean = (valid.dropDuplicates(["transaction_id"])
             .withColumn("customer_pid", pseudonymize_col("customer_id"))
             .withColumn("card_pid", pseudonymize_col("card_id"))
             .withColumn("lat", F.round("lat", 2))           # minimisation : ~1 km
             .withColumn("lon", F.round("lon", 2))
             .withColumn("tx_date", F.to_date("event_ts"))
             .withColumn("country", F.upper("country"))
             .withColumn("silver_ts", F.current_timestamp())
             .drop("customer_id", "card_id"))
    merge_or_create(spark, clean, path("silver" + SUFFIX, "transactions"),
                    "t.transaction_id = s.transaction_id", partition="tx_date")
    print(f"[silver] batch {batch_id}: transactions fusionnées")


# ------------------------------------------------------------------ CDC
def latest_per_key(df, key):
    w = Window.partitionBy(key).orderBy(F.col("__source_ts_ms").desc_nulls_last(), F.col("offset").desc())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def apply_cdc(spark, df, target, key):
    df = df.withColumn("_deleted", F.coalesce(F.col("__deleted") == "true", F.lit(False)))
    if not DeltaTable.isDeltaTable(spark, target):
        df.filter("NOT _deleted").drop("_deleted").write.format("delta").save(target)
        return
    cols = [c for c in df.columns if c != "_deleted"]
    (DeltaTable.forPath(spark, target).alias("t")
     .merge(df.alias("s"), f"t.{key} = s.{key}")
     .whenMatchedDelete(condition="s._deleted")
     .whenMatchedUpdate(set={c: f"s.{c}" for c in cols})
     .whenNotMatchedInsert(condition="NOT s._deleted", values={c: f"s.{c}" for c in cols})
     .execute())


def process_customers(batch, batch_id):
    if batch.isEmpty():
        return
    spark = batch.sparkSession
    parsed = (batch.filter(F.col("raw_value").isNotNull())
              .select(F.from_json("raw_value", CUSTOMER_SCHEMA).alias("j"), "offset")
              .select("j.*", "offset").filter("customer_id IS NOT NULL"))
    latest = latest_per_key(parsed, "customer_id")
    birth = F.when(F.col("birth_date").contains("-"), F.to_date("birth_date")) \
             .otherwise(F.date_add(F.lit("1970-01-01").cast("date"), F.col("birth_date").cast("int")))
    age = F.floor(F.months_between(F.current_date(), birth) / 12)
    clean = latest.select(
        pseudonymize_col("customer_id").alias("customer_pid"),
        # minimisation RGPD : ni nom, ni email, ni téléphone, ni IBAN, ni date de naissance
        F.when(age < 25, "18-24").when(age < 35, "25-34").when(age < 50, "35-49")
         .when(age < 65, "50-64").otherwise("65+").alias("age_bracket"),
        "city", F.round("home_lat", 2).alias("home_lat"), F.round("home_lon", 2).alias("home_lon"),
        "segment", "consent_marketing", "__deleted",
        F.col("__source_ts_ms").alias("source_ts_ms"),
        F.current_timestamp().alias("silver_ts"))
    apply_cdc(spark, clean, path("silver" + SUFFIX, "customers"), "customer_pid")
    print(f"[silver] batch {batch_id}: CDC clients appliqué")


def process_merchants(batch, batch_id):
    if batch.isEmpty():
        return
    spark = batch.sparkSession
    parsed = (batch.filter(F.col("raw_value").isNotNull())
              .select(F.from_json("raw_value", MERCHANT_SCHEMA).alias("j"), "offset")
              .select("j.*", "offset").filter("merchant_id IS NOT NULL"))
    clean = (latest_per_key(parsed, "merchant_id")
             .select("merchant_id", "name", "mcc_category", "city", "country", "risk_level",
                     "__deleted", F.col("__source_ts_ms").alias("source_ts_ms"),
                     F.current_timestamp().alias("silver_ts")))
    apply_cdc(spark, clean, path("silver" + SUFFIX, "merchants"), "merchant_id")
    print(f"[silver] batch {batch_id}: CDC marchands appliqué")


def run_stream(spark, name, fn):
    src = path(BRONZE, name)
    if not DeltaTable.isDeltaTable(spark, src):
        print(f"[silver] {src} absent, ignoré"); return
    # skipChangeCommits : ignore les DELETE RGPD/rétention faits sur Bronze
    q = (spark.readStream.format("delta").option("skipChangeCommits", "true").load(src)
         .writeStream.foreachBatch(fn)
         .option("checkpointLocation", checkpoint(f"silver_{name}{SUFFIX}"))
         .trigger(availableNow=True).start())
    q.awaitTermination()


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--replay", action="store_true", help="reconstruit Silver depuis bronze_replay")
    args = ap.parse_args()
    if args.replay:
        BRONZE, SUFFIX = "bronze_replay", "_replay"
        for p in [f"{LAKE}/silver_replay"] + [checkpoint(f"silver_{n}_replay") for n in
                                               ("transactions", "customers_cdc", "merchants_cdc")]:
            shutil.rmtree(p, ignore_errors=True)
    spark = get_spark("fg-silver")
    run_stream(spark, "customers_cdc", process_customers)
    run_stream(spark, "merchants_cdc", process_merchants)
    run_stream(spark, "transactions", process_transactions)
    print("Silver OK")
