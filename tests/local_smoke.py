"""
Test de fumée SANS Docker : simule la couche Bronze à partir de fichiers générés
(même format que les messages Kafka/Debezium) puis exécute Silver -> Gold -> ML.

  pip install pyspark==3.5.3 delta-spark==3.2.1 great_expectations==0.18.21 mlflow==2.16.2 faker pyyaml
  python tests/local_smoke.py --n 60000
"""
import argparse
import json
import os
import subprocess
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RUN = os.path.join(ROOT, "local_run")
env = dict(os.environ, LAKEHOUSE_PATH=f"{RUN}/lakehouse", MODEL_PATH=f"{RUN}/models",
           EXPORT_TO_POSTGRES="false", SPARK_NO_KAFKA="1", PYTHONPATH=ROOT,
           MLFLOW_TRACKING_URI=f"file://{RUN}/mlruns", CATALOG_OUT=f"{RUN}/catalog")
SHIM = os.getenv("FG_SHIM")  # option : émulation Delta->Parquet si Maven inaccessible
if SHIM:
    env["PYTHONPATH"] = SHIM + os.pathsep + ROOT
    sys.path.insert(0, SHIM)
sys.path.insert(0, os.path.join(ROOT, "generator"))
sys.path.insert(0, os.path.join(ROOT, "spark"))


def build_bronze(n):
    os.environ.update(env)
    from fraudsim import TransactionSimulator, gen_customers, gen_merchants, iter_backfill
    from common import get_spark, path
    from pyspark.sql import functions as F

    cs, ms = gen_customers(2000), gen_merchants(400)
    sim = TransactionSimulator(cs, ms)
    tx = [json.dumps(e) for e in iter_backfill(sim, n, 30)]
    cdc_c = [json.dumps({**c, "__op": "c", "__source_ts_ms": 1, "__deleted": "false"}) for c in cs]
    cdc_m = [json.dumps({**m, "__op": "c", "__source_ts_ms": 1, "__deleted": "false"}) for m in ms]
    spark = get_spark("smoke-bronze")
    for name, vals, topic in [("transactions", tx, "transactions"), ("customers_cdc", cdc_c, "cdc.public.customers"),
                              ("merchants_cdc", cdc_m, "cdc.public.merchants")]:
        df = (spark.createDataFrame([(i, v) for i, v in enumerate(vals)], "offset long, raw_value string")
              .select(F.lit(None).cast("string").alias("kafka_key"), "raw_value", F.lit(topic).alias("topic"),
                      F.lit(0).alias("partition"), "offset", F.current_timestamp().alias("kafka_ts"),
                      F.current_timestamp().alias("ingestion_ts"), F.lit(f"kafka://{topic}").alias("source"),
                      F.current_date().alias("ingestion_date")))
        df.write.format("delta").mode("overwrite").partitionBy("ingestion_date").save(path("bronze", name))
        print(f"bronze/{name}: {len(vals)}")
    spark.stop()


def run(script, *args):
    print(f"\n>>> {script} {' '.join(args)}")
    subprocess.run([sys.executable, os.path.join(ROOT, script), *args], env=env, check=True)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--n", type=int, default=60000)
    a = ap.parse_args()
    subprocess.run(["rm", "-rf", RUN])
    build_bronze(a.n)
    run("spark/jobs/silver_transform.py")
    run("spark/jobs/gold_build.py")
    run("spark/jobs/train_model.py")
    run("spark/jobs/cube_query.py")
    run("governance/generate_catalog.py")
    print("\nSMOKE TEST OK")
