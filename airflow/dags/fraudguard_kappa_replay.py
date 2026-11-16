"""
DAG de RETRAITEMENT KAPPA (déclenchement manuel).

Démontre la propriété clé de l'architecture Kappa : après un changement de logique
métier (ex. fenêtre de vélocité 1 h -> 30 min, logique v2), on ne maintient PAS un
second code batch : on REJOUE le journal Kafka depuis l'offset le plus ancien avec
le même code de streaming, puis on reconstruit Silver et Gold.

Déclencher avec la conf : {"logic_version": "v2"}
"""
from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator

JOBS = "/opt/fraudguard/spark/jobs"

with DAG(
    dag_id="fraudguard_kappa_replay",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    params={"logic_version": "v2"},
    tags=["fraudguard", "kappa", "replay"],
) as dag:
    reset = BashOperator(
        task_id="reset_replay_area",
        bash_command="rm -rf /data/lakehouse/bronze_replay /data/lakehouse/_checkpoints/bronze_*_replay && echo reset",
    )
    replay = BashOperator(task_id="replay_kafka_log_to_bronze",
                          bash_command=f"python {JOBS}/bronze_ingest.py --replay")
    silver = BashOperator(task_id="rebuild_silver_from_replay",
                          bash_command=f"python {JOBS}/silver_transform.py --replay")
    gold = BashOperator(task_id="rebuild_gold_new_logic",
                        bash_command=f"python {JOBS}/gold_build.py --replay "
                                     "--logic-version {{ params.logic_version }}")
    retrain = BashOperator(task_id="retrain_model", bash_command=f"python {JOBS}/train_model.py")

    reset >> replay >> silver >> gold >> retrain
