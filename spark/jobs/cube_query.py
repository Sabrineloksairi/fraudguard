"""
ANALYTICS — exposition du cube Gold en Spark SQL (tables Delta enregistrées dans le catalogue).

Démontre les opérations OLAP : slice, dice, drill-down, roll-up sur gold.cube_fraud.
Usage : python cube_query.py            (affiche les requêtes types)
        python cube_query.py --sql "SELECT ..."
"""
import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from common import get_spark, path  # noqa: E402

TABLES = ["fraud_features", "cube_fraud", "kpi_daily", "customer_profile", "fraud_scenarios", "fraud_scores"]

QUERIES = {
    "Roll-up : total global (grouping_level = 15)":
        "SELECT tx_count, total_amount, fraud_count, fraud_rate_pct FROM gold.cube_fraud WHERE grouping_level = 15",
    "Slice : taux de fraude par canal":
        """SELECT channel, tx_count, fraud_count, fraud_rate_pct FROM gold.cube_fraud
           WHERE tx_date IS NULL AND mcc_category IS NULL AND customer_city IS NULL AND channel IS NOT NULL
           ORDER BY fraud_rate_pct DESC""",
    "Dice : canal x catégorie (top 10 risque)":
        """SELECT channel, mcc_category, tx_count, fraud_rate_pct, fraud_amount FROM gold.cube_fraud
           WHERE tx_date IS NULL AND customer_city IS NULL AND channel IS NOT NULL AND mcc_category IS NOT NULL
           ORDER BY fraud_rate_pct DESC LIMIT 10""",
    "Drill-down : ville -> canal pour Casablanca":
        """SELECT customer_city, channel, tx_count, fraud_rate_pct FROM gold.cube_fraud
           WHERE tx_date IS NULL AND mcc_category IS NULL AND customer_city = 'Casablanca'
           ORDER BY channel NULLS FIRST""",
    "Tendance : 7 derniers jours":
        "SELECT * FROM gold.kpi_daily ORDER BY tx_date DESC LIMIT 7",
}


def register(spark):
    spark.sql("CREATE DATABASE IF NOT EXISTS gold")
    for t in TABLES:
        p = path("gold", t)
        if os.path.exists(p) or p.startswith("s3"):
            spark.sql(f"CREATE TABLE IF NOT EXISTS gold.{t} USING DELTA LOCATION '{p}'")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--sql")
    a = ap.parse_args()
    spark = get_spark("fg-cube")
    register(spark)
    if a.sql:
        spark.sql(a.sql).show(50, truncate=False)
    else:
        for title, q in QUERIES.items():
            print(f"\n=== {title} ===")
            spark.sql(q).show(20, truncate=False)
