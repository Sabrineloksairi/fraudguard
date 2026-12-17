# Fiche de contribution individuelle — FraudGuard

Projet *Processus Décisionnel Big Data* — EMSI, Génie Informatique 4e année
Encadrante : **Soukaina Gouraguine**

| Membre | Rôle | Responsabilités principales | Fichiers |
|---|---|---|---|
| **Sabrine Loksairi** | Ingestion, lakehouse & qualité | Kafka (KRaft), Debezium CDC, simulateur de données, couches Bronze/Silver Delta, Great Expectations, quarantaine, pseudonymisation, déploiement Docker | `docker-compose.yml`, `connect/`, `postgres/`, `generator/`, `spark/jobs/bronze_ingest.py`, `spark/jobs/silver_transform.py`, `quality/` |
| **Aya Haffari** | Analytics & ML | Features comportementales, cube Spark SQL, KPI, entraînement et évaluation MLlib, suivi MLflow, promotion du modèle | `spark/jobs/gold_build.py`, `spark/jobs/cube_query.py`, `spark/jobs/train_model.py` |
| **Abderrahmane Elfarouki** | Orchestration, visualisation & gouvernance | DAG Airflow (pipeline + rejeu Kappa), dashboards Superset et Grafana, scoring temps réel, catalogue, rôles de sécurité, RGPD | `airflow/dags/`, `superset/`, `grafana/`, `spark/jobs/realtime_monitor.py`, `governance/`, `docs/rgpd.md` |

## Travail commun
Choix de l'architecture Kappa, schéma d'architecture, tests de bout en bout, rapport technique et soutenance.
