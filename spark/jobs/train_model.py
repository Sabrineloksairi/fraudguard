"""
MACHINE LEARNING — détection de fraude avec Spark MLlib, suivi MLflow.

 - split TEMPOREL (80 % le plus ancien = train, 20 % récent = test) : pas de fuite du futur
 - déséquilibre de classes (~1,5 % de fraude) : pondération des exemples (weightCol)
 - 3 modèles comparés : Régression logistique (baseline), Random Forest, GBT
 - métriques : AUC-PR (métrique principale, adaptée au déséquilibre), AUC-ROC,
   précision / rappel / F1 au seuil optimal
 - promotion : le meilleur modèle est enregistré dans le Model Registry MLflow
   (alias "champion") s'il bat le champion actuel, et sauvegardé pour le temps réel
"""
import json
import os
import sys
import tempfile
from datetime import datetime

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import mlflow  # noqa: E402
import mlflow.spark  # noqa: E402
from mlflow.tracking import MlflowClient  # noqa: E402
from pyspark.ml import Pipeline  # noqa: E402
from pyspark.ml.classification import GBTClassifier, LogisticRegression, RandomForestClassifier  # noqa: E402
from pyspark.ml.evaluation import BinaryClassificationEvaluator  # noqa: E402
from pyspark.ml.feature import OneHotEncoder, StandardScaler, StringIndexer, VectorAssembler  # noqa: E402
from pyspark.ml.functions import vector_to_array  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from common import MODEL_PATH, get_spark, path, write_pg  # noqa: E402

MODEL_NAME = "fraudguard-detector"
CAT = ["channel", "mcc_category", "risk_level", "segment", "age_bracket"]
NUM = ["log_amount", "hour", "is_weekend", "is_night", "is_foreign", "distance_home_km",
       "tx_count_window", "amount_sum_24h", "amount_ratio_avg", "secs_since_last_tx", "is_new_device"]


def feature_stages():
    idx = [StringIndexer(inputCol=c, outputCol=f"{c}_idx", handleInvalid="keep") for c in CAT]
    ohe = OneHotEncoder(inputCols=[f"{c}_idx" for c in CAT], outputCols=[f"{c}_ohe" for c in CAT])
    asm = VectorAssembler(inputCols=NUM + [f"{c}_ohe" for c in CAT], outputCol="raw_features",
                          handleInvalid="keep")
    scaler = StandardScaler(inputCol="raw_features", outputCol="features")
    return idx + [ohe, asm, scaler]


def candidates():
    common = dict(featuresCol="features", labelCol="is_fraud", weightCol="weight")
    return {
        "logistic_regression": LogisticRegression(maxIter=50, regParam=0.01, **common),
        "random_forest": RandomForestClassifier(numTrees=60, maxDepth=8, seed=42, **common),
        "gbt": GBTClassifier(maxIter=40, maxDepth=5, seed=42, **common),
    }


def evaluate(pred):
    auc_pr = BinaryClassificationEvaluator(labelCol="is_fraud", metricName="areaUnderPR").evaluate(pred)
    auc_roc = BinaryClassificationEvaluator(labelCol="is_fraud", metricName="areaUnderROC").evaluate(pred)
    p = pred.withColumn("p1", vector_to_array("probability")[1]).select("p1", "is_fraud").cache()
    best = {"f1": -1}
    for thr in [0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9]:
        r = p.agg(F.sum(((F.col("p1") >= thr) & (F.col("is_fraud") == 1)).cast("int")).alias("tp"),
                  F.sum(((F.col("p1") >= thr) & (F.col("is_fraud") == 0)).cast("int")).alias("fp"),
                  F.sum(((F.col("p1") < thr) & (F.col("is_fraud") == 1)).cast("int")).alias("fn"),
                  F.sum(((F.col("p1") < thr) & (F.col("is_fraud") == 0)).cast("int")).alias("tn")).first()
        prec = r.tp / (r.tp + r.fp) if (r.tp + r.fp) else 0.0
        rec = r.tp / (r.tp + r.fn) if (r.tp + r.fn) else 0.0
        f1 = 2 * prec * rec / (prec + rec) if (prec + rec) else 0.0
        if f1 > best["f1"]:
            best = {"threshold": thr, "precision": prec, "recall": rec, "f1": f1,
                    "tp": r.tp, "fp": r.fp, "fn": r.fn, "tn": r.tn}
    p.unpersist()
    return {"auc_pr": auc_pr, "auc_roc": auc_roc, **best}


def importances(transformed, clf_model):
    """Importance des variables (arbres) ou |coefficients| (régression logistique)."""
    try:
        meta = transformed.schema["raw_features"].metadata["ml_attr"]["attrs"]
        names = sorted([a for grp in meta.values() for a in grp], key=lambda a: a["idx"])
        names = [a["name"] for a in names]
    except Exception:
        names = None
    if hasattr(clf_model, "featureImportances"):
        vals = clf_model.featureImportances.toArray().tolist()
    elif hasattr(clf_model, "coefficients"):
        vals = [abs(v) for v in clf_model.coefficients.toArray().tolist()]
    else:
        return {}
    names = names or [f"f{i}" for i in range(len(vals))]
    return dict(sorted(zip(names, vals), key=lambda kv: -kv[1])[:20])


def main():
    spark = get_spark("fg-train")
    mlflow.set_tracking_uri(os.getenv("MLFLOW_TRACKING_URI", "http://mlflow:5000"))
    mlflow.set_experiment("fraudguard-fraud-detection")

    df = spark.read.format("delta").load(path("gold", "fraud_features")).fillna(0, subset=NUM)
    cutoff = df.selectExpr("percentile_approx(cast(event_ts as long), 0.8)").first()[0]
    train = df.filter(F.col("event_ts").cast("long") <= cutoff)
    test = df.filter(F.col("event_ts").cast("long") > cutoff)

    pos = train.filter("is_fraud = 1").count()
    neg = train.filter("is_fraud = 0").count()
    ratio = neg / max(pos, 1)
    train = train.withColumn("weight", F.when(F.col("is_fraud") == 1, F.lit(ratio)).otherwise(F.lit(1.0))).cache()
    test = test.withColumn("weight", F.lit(1.0)).cache()
    print(f"train={train.count()} (fraudes={pos}), test={test.count()}, poids classe positive={ratio:.1f}")

    results = {}
    with mlflow.start_run(run_name=f"training_{datetime.utcnow():%Y%m%d_%H%M}") as parent:
        mlflow.log_params({"train_rows": train.count(), "test_rows": test.count(), "fraud_rate_train":
                           pos / max(pos + neg, 1), "split": "temporal_80_20", "class_weight": round(ratio, 2),
                           "features": ",".join(NUM + CAT)})
        for name, clf in candidates().items():
            with mlflow.start_run(run_name=name, nested=True) as run:
                pipe = Pipeline(stages=feature_stages() + [clf])
                model = pipe.fit(train)
                pred = model.transform(test)
                m = evaluate(pred)
                mlflow.log_params({"algorithm": name, **{k: str(v) for k, v in clf.extractParamMap().items()
                                                           if k.name in ("maxIter", "maxDepth", "numTrees", "regParam")}})
                mlflow.log_metrics({k: float(v) for k, v in m.items()})
                imp = importances(pred, model.stages[-1])
                with tempfile.TemporaryDirectory() as d:
                    fp = os.path.join(d, "feature_importances.json")
                    json.dump(imp, open(fp, "w"), indent=2)
                    mlflow.log_artifact(fp)
                mlflow.spark.log_model(model, "model")
                results[name] = {"metrics": m, "run_id": run.info.run_id, "model": model}
                print(f"  {name:20s} AUC-PR={m['auc_pr']:.4f} AUC-ROC={m['auc_roc']:.4f} "
                      f"F1={m['f1']:.3f} (seuil {m['threshold']})")

        best_name = max(results, key=lambda k: results[k]["metrics"]["auc_pr"])
        best = results[best_name]
        mlflow.log_param("best_model", best_name)
        mlflow.log_metric("best_auc_pr", best["metrics"]["auc_pr"])

        # ---------------- Promotion (Model Registry)
        promoted = True
        client = MlflowClient()
        try:
            champ = client.get_model_version_by_alias(MODEL_NAME, "champion")
            champ_pr = client.get_run(champ.run_id).data.metrics.get("auc_pr", 0)
            promoted = best["metrics"]["auc_pr"] >= champ_pr
            print(f"champion actuel AUC-PR={champ_pr:.4f}")
        except Exception:
            print("aucun champion existant")
        if promoted:
            try:
                mv = mlflow.register_model(f"runs:/{best['run_id']}/model", MODEL_NAME)
                client.set_registered_model_alias(MODEL_NAME, "champion", mv.version)
                print(f"modèle {best_name} promu champion (version {mv.version})")
            except Exception as e:
                print("registry indisponible :", str(e)[:120])
            best["model"].write().overwrite().save(os.path.join(MODEL_PATH, "fraud_model"))
            json.dump({"name": best_name, "threshold": best["metrics"]["threshold"], "run_id": best["run_id"],
                       "auc_pr": best["metrics"]["auc_pr"]},
                      open(os.path.join(MODEL_PATH, "fraud_model_meta.json"), "w"))

        # ---------------- Scores du meilleur modèle sur le jeu de test (pour Superset)
        scored = (best["model"].transform(test)
                  .withColumn("fraud_probability", F.round(vector_to_array("probability")[1], 4))
                  .withColumn("predicted", (F.col("fraud_probability") >= best["metrics"]["threshold"]).cast("int"))
                  .select("transaction_id", "event_ts", "customer_pid", "merchant_id", "amount", "channel",
                          "country", "mcc_category", "is_fraud", "fraud_probability", "predicted"))
        scored.write.format("delta").mode("overwrite").save(path("gold", "fraud_scores"))
        write_pg(scored.filter("fraud_probability >= 0.3"), "gold.fraud_scores")

        rows = [(datetime.utcnow(), r["run_id"], n, k, float(v), bool(promoted and n == best_name))
                for n, r in results.items() for k, v in r["metrics"].items()]
        try:
            write_pg(spark.createDataFrame(rows, "run_ts timestamp, run_id string, model_name string, "
                                                 "metric string, value double, promoted boolean"),
                     "monitoring.ml_metrics", mode="append")
        except Exception as e:
            print("ml_metrics non exporté :", str(e)[:120])
        print(f"BEST={best_name} RUN={parent.info.run_id}")


if __name__ == "__main__":
    main()
