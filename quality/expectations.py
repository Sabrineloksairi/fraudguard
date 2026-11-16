"""
Contrôles qualité Great Expectations appliqués à l'ENTRÉE de la couche Silver.

Deux niveaux :
  1. suite GE (statistique, niveau dataset) -> résultats journalisés (JSON + Postgres
     monitoring.dq_results -> Grafana) ; le job échoue si une attente CRITIQUE échoue.
  2. règles ligne à ligne (mêmes règles, en Spark) -> lignes invalides en quarantaine.
"""
import json
import os
from datetime import datetime

from great_expectations.dataset import SparkDFDataset
from pyspark.sql import functions as F

CURRENCIES = ["MAD"]
CHANNELS = ["POS", "ECOM", "ATM"]

def row_rules():
    """Règles ligne à ligne (utilisées pour la quarantaine)."""
    return {
        "transaction_id_not_null": F.col("transaction_id").isNotNull(),
        "customer_id_not_null": F.col("customer_id").isNotNull(),
        "amount_positive": (F.col("amount") > 0) & (F.col("amount") <= 100000),
        "currency_valid": F.col("currency").isin(CURRENCIES),
        "channel_valid": F.col("channel").isin(CHANNELS),
        "event_ts_parsable": F.col("event_ts").isNotNull(),
    }


def split_valid(df):
    cond = None
    reasons = []
    for name, rule in row_rules().items():
        ok = F.coalesce(rule, F.lit(False))
        cond = ok if cond is None else cond & ok
        reasons.append(F.when(~ok, F.lit(name)))
    df = df.withColumn("_valid", cond).withColumn("_dq_errors", F.concat_ws(",", *reasons))
    valid = df.filter("_valid").drop("_valid", "_dq_errors")
    invalid = df.filter("NOT _valid").drop("_valid")
    return valid, invalid


def run_transactions_suite(df, out_dir):
    """Suite GE sur le micro-lot brut typé. Retourne (succès_critique, liste_résultats)."""
    ge_df = SparkDFDataset(df)
    critical = [
        ge_df.expect_column_to_exist("transaction_id"),
        ge_df.expect_column_values_to_not_be_null("transaction_id"),
        ge_df.expect_column_values_to_not_be_null("event_ts"),
    ]
    tolerant = [  # tolérées jusqu'à 1 % (les lignes fautives partent en quarantaine)
        ge_df.expect_column_values_to_not_be_null("customer_id", mostly=0.99),
        ge_df.expect_column_values_to_be_between("amount", min_value=0.01, max_value=100000, mostly=0.99),
        ge_df.expect_column_values_to_be_in_set("currency", CURRENCIES, mostly=0.99),
        ge_df.expect_column_values_to_be_in_set("channel", CHANNELS),
        ge_df.expect_column_values_to_be_in_set("is_fraud", [0, 1]),
        ge_df.expect_column_values_to_be_between("lat", min_value=-90, max_value=90),
        ge_df.expect_column_values_to_be_between("lon", min_value=-180, max_value=180),
        ge_df.expect_column_values_to_be_unique("transaction_id", mostly=0.98),
    ]
    run_ts = datetime.utcnow()
    rows = []
    for r in critical + tolerant:
        cfg = r.expectation_config
        res = r.result or {}
        rows.append({
            "run_ts": run_ts, "dataset": "silver.transactions(input)",
            "expectation": cfg.expectation_type, "column_name": cfg.kwargs.get("column"),
            "success": bool(r.success),
            "unexpected_pct": float(res.get("unexpected_percent") or 0.0),
            "rows_checked": int(res.get("element_count") or 0),
        })
    os.makedirs(out_dir, exist_ok=True)
    with open(os.path.join(out_dir, f"ge_transactions_{run_ts:%Y%m%d_%H%M%S}.json"), "w") as f:
        json.dump(rows, f, default=str, indent=2)
    critical_ok = all(r.success for r in critical)
    return critical_ok, rows
