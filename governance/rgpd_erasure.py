"""
RGPD — Droit à l'effacement (article 17).

  python rgpd_erasure.py --customer-id 42

1. supprime le client dans la source (bank.customers) -> Debezium propage un DELETE
   (la couche Silver applique la suppression au prochain run)
2. supprime immédiatement toutes ses lignes dans Bronze / Silver / Gold (Delta DELETE)
3. VACUUM (rétention 0 h) pour purger physiquement les anciennes versions des fichiers
4. journalise la demande (governance.erasure_log) sans conserver de donnée personnelle
"""
import argparse
import os
import sys
from datetime import datetime

import psycopg2

sys.path.insert(0, "/opt/fraudguard/spark")
sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "spark"))
from delta.tables import DeltaTable  # noqa: E402

from common import LAKE, get_spark, pseudonymize_value  # noqa: E402

TARGETS = {  # table -> condition de suppression
    "silver/transactions": "customer_pid = '{pid}'",
    "silver/customers": "customer_pid = '{pid}'",
    "gold/fraud_features": "customer_pid = '{pid}'",
    "gold/customer_profile": "customer_pid = '{pid}'",
    "gold/fraud_scores": "customer_pid = '{pid}'",
    "silver/quarantine_transactions": "customer_id = {cid}",
    # Bronze : JSON brut -> recherche par champ customer_id
    "bronze/transactions": "get_json_object(raw_value, '$.customer_id') = '{cid}'",
    "bronze/customers_cdc": "get_json_object(raw_value, '$.customer_id') = '{cid}'",
}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--customer-id", type=int, required=True)
    ap.add_argument("--skip-source", action="store_true")
    a = ap.parse_args()
    pid = pseudonymize_value(a.customer_id)

    if not a.skip_source:
        with psycopg2.connect(host=os.getenv("SERVING_HOST", "postgres"), dbname="bank", user="postgres",
                              password=os.getenv("POSTGRES_PASSWORD", "postgres")) as c, c.cursor() as cur:
            cur.execute("DELETE FROM customers WHERE customer_id = %s", (a.customer_id,))
            print(f"source : {cur.rowcount} ligne supprimée (DELETE propagé par CDC)")

    spark = get_spark("fg-rgpd-erasure")
    total = 0
    for table, cond in TARGETS.items():
        p = f"{LAKE}/{table}"
        if not DeltaTable.isDeltaTable(spark, p):
            continue
        cond = cond.format(pid=pid, cid=a.customer_id)
        n = spark.read.format("delta").load(p).filter(cond).count()
        if n:
            DeltaTable.forPath(spark, p).delete(cond)
            DeltaTable.forPath(spark, p).vacuum(0)
        total += n
        print(f"  {table:35s} {n} ligne(s) effacée(s)")

    with psycopg2.connect(host=os.getenv("SERVING_HOST", "postgres"), dbname="serving", user="etl_writer",
                          password=os.getenv("ETL_WRITER_PASSWORD", "etl_writer_pwd")) as c, c.cursor() as cur:
        cur.execute("""CREATE TABLE IF NOT EXISTS governance.erasure_log
                       (request_ts timestamp, subject_pid_hash varchar(64), rows_erased bigint)""")
        cur.execute("INSERT INTO governance.erasure_log VALUES (%s, %s, %s)", (datetime.utcnow(), pid, total))
        cur.execute("DELETE FROM gold.fraud_scores WHERE customer_pid = %s", (pid,))
        cur.execute("DELETE FROM monitoring.realtime_alerts WHERE customer_pid = %s", (pid,))
    print(f"Effacement terminé : {total} lignes. Le client {a.customer_id} n'est plus présent dans le lakehouse.")


if __name__ == "__main__":
    main()
