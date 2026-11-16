"""
DAG principal FraudGuard — orchestre toute la chaîne de la couche Bronze au dashboard.

 check_bronze >> bronze_to_silver (Great Expectations) >> build_gold >> train_model (MLflow)
             >> [spark_sql_cube, update_catalog] >> rgpd_retention

Le flux Kafka -> Bronze tourne en continu (service spark-bronze) ; ce DAG traite
incrémentalement ce qui est arrivé depuis le dernier run (checkpoints Structured Streaming).
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

JOBS = "/opt/fraudguard/spark/jobs"
GOV = "/opt/fraudguard/governance"

default_args = {
    "owner": "fraudguard",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    "execution_timeout": timedelta(minutes=45),
}


def check_bronze():
    import os
    p = "/data/lakehouse/bronze/transactions/_delta_log"
    if not os.path.isdir(p):
        raise FileNotFoundError("Bronze vide : le service spark-bronze tourne-t-il ?")
    print("Bronze présent :", len(os.listdir(p)), "commits")


with DAG(
    dag_id="fraudguard_pipeline",
    description="Bronze -> Silver (GE) -> Gold -> ML (MLflow) -> Catalogue / RGPD",
    start_date=datetime(2026, 1, 1),
    schedule="@hourly",
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["fraudguard", "lakehouse", "mlops"],
) as dag:
    t_check = PythonOperator(task_id="check_bronze", python_callable=check_bronze)

    t_silver = BashOperator(task_id="bronze_to_silver_with_great_expectations",
                            bash_command=f"python {JOBS}/silver_transform.py")

    t_gold = BashOperator(task_id="build_gold_features_cube_kpi",
                          bash_command=f"python {JOBS}/gold_build.py --logic-version {{{{ var.value.get('logic_version', 'v1') }}}}")

    t_train = BashOperator(task_id="train_evaluate_promote_model",
                           bash_command=f"python {JOBS}/train_model.py")

    t_cube = BashOperator(task_id="spark_sql_cube_checks",
                          bash_command=f"python {JOBS}/cube_query.py")

    t_catalog = BashOperator(task_id="update_data_catalog",
                             bash_command=f"python {GOV}/generate_catalog.py")

    t_retention = BashOperator(task_id="rgpd_retention_purge",
                               bash_command=f"python {GOV}/rgpd_retention.py")

    t_check >> t_silver >> t_gold >> t_train >> [t_cube, t_catalog] >> t_retention
