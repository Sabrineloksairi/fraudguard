"""
CATALOGUE DE MÉTADONNÉES — fusionne les métadonnées métier (catalog.yaml) avec les
métadonnées techniques lues dans Delta Lake (schéma, volumétrie, version, dernier
commit), puis :
  - pose des TBLPROPERTIES sur chaque table Delta (owner, classification, pii)
  - publie le catalogue dans Postgres (governance.data_catalog, lisible dans Superset)
  - génère docs/data_catalog.md et un lineage.json
"""
import json
import os
import sys
from datetime import datetime

import yaml

sys.path.insert(0, "/opt/fraudguard/spark")
sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "spark"))
from delta.tables import DeltaTable  # noqa: E402

from common import LAKE, get_spark, write_pg  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))


def main():
    meta = yaml.safe_load(open(os.path.join(HERE, "catalog.yaml")))
    spark = get_spark("fg-catalog")
    rows, md = [], ["# Catalogue de données FraudGuard", f"_Généré le {datetime.utcnow():%Y-%m-%d %H:%M} UTC_", ""]
    lineage = []
    for name, info in meta["datasets"].items():
        p = f"{LAKE}/{name}"
        if not DeltaTable.isDeltaTable(spark, p):
            continue
        dt = DeltaTable.forPath(spark, p)
        hist = dt.history(1).select("version", "timestamp", "operation").first()
        df = spark.read.format("delta").load(p)
        n = df.count()
        schema = ", ".join(f"{f.name}:{f.dataType.simpleString()}" for f in df.schema.fields)
        pii = ",".join(info.get("pii", [])) or "aucune"
        props = {"fg.owner": meta["owners"][info["owner"]], "fg.classification": info["classification"],
                 "fg.pii": pii, "fg.retention_days": str(info["retention_days"])}
        sets = ", ".join(f"'{k}' = '{v}'" for k, v in props.items())
        spark.sql(f"ALTER TABLE delta.`{p}` SET TBLPROPERTIES ({sets})")
        rows.append((name, info["description"], meta["owners"][info["owner"]], info["classification"], pii,
                     int(info["retention_days"]), ",".join(info.get("lineage", [info.get("source", "")])),
                     n, int(hist.version), hist.timestamp, schema, datetime.utcnow()))
        for src in info.get("lineage", []):
            lineage.append({"from": src, "to": name})
        md += [f"## {name}", f"- **Description** : {info['description']}",
               f"- **Propriétaire** : {meta['owners'][info['owner']]}",
               f"- **Classification** : {info['classification']} — **Données personnelles** : {pii}",
               f"- **Rétention** : {info['retention_days']} jours — **Lignes** : {n:,} — "
               f"**Version Delta** : {hist.version} ({hist.operation})",
               f"- **Lignage** : {', '.join(info.get('lineage', [info.get('source', '-')]))}",
               f"- **Schéma** : `{schema}`", ""]
    cols = ("dataset string, description string, owner string, classification string, pii string, "
            "retention_days int, lineage string, row_count long, delta_version int, last_commit timestamp, "
            "schema string, cataloged_at timestamp")
    if rows:
        write_pg(spark.createDataFrame(rows, cols), "governance.data_catalog")
    out = os.getenv("CATALOG_OUT", f"{LAKE}/../catalog")
    os.makedirs(out, exist_ok=True)
    open(os.path.join(out, "data_catalog.md"), "w").write("\n".join(md))
    json.dump(lineage, open(os.path.join(out, "lineage.json"), "w"), indent=2)
    print(f"Catalogue : {len(rows)} jeux de données -> {out}")


if __name__ == "__main__":
    main()
