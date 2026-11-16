"""
RGPD — Limitation de la conservation : purge des données au-delà de la durée de
rétention définie dans catalog.yaml, puis VACUUM (suppression physique).
Exécuté à chaque run du DAG Airflow.
"""
import os
import sys

import yaml

sys.path.insert(0, "/opt/fraudguard/spark")
sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "spark"))
from delta.tables import DeltaTable  # noqa: E402

from common import LAKE, get_spark  # noqa: E402

DATE_COL = {"bronze": "ingestion_date", "silver/transactions": "tx_date", "gold/fraud_features": "tx_date",
            "silver/quarantine_transactions": "quarantined_at"}

if __name__ == "__main__":
    meta = yaml.safe_load(open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "catalog.yaml")))
    spark = get_spark("fg-retention")
    for name, info in meta["datasets"].items():
        col = DATE_COL.get(name) or DATE_COL.get(name.split("/")[0])
        p = f"{LAKE}/{name}"
        if not col or not DeltaTable.isDeltaTable(spark, p):
            continue
        cond = f"{col} < date_sub(current_date(), {info['retention_days']})"
        n = spark.read.format("delta").load(p).filter(cond).count()
        if n:
            DeltaTable.forPath(spark, p).delete(cond)
        DeltaTable.forPath(spark, p).vacuum(168)  # garde 7 jours de time-travel
        print(f"{name:35s} rétention {info['retention_days']} j -> {n} ligne(s) purgée(s)")
