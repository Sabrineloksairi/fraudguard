# Fiche de contribution individuelle

> Remplacer les noms. Chaque membre complète sa section (ce qu'il a fait, difficultés, ce qu'il a appris).

| Membre | Rôle | Responsabilités principales | Fichiers |
|---|---|---|---|
| **Membre 1** — Sabrine Loksairi *(à ajuster)* | Ingestion, Lakehouse & Qualité | Kafka (KRaft), Debezium CDC, simulateur, Bronze/Silver Delta, Great Expectations, quarantaine, pseudonymisation | `docker-compose.yml` (ingestion), `connect/`, `postgres/`, `generator/`, `spark/jobs/bronze_ingest.py`, `spark/jobs/silver_transform.py`, `quality/` |
| **Membre 2** — *Nom* | Analytics & ML | Features comportementales, cube Spark SQL, KPI, entraînement/évaluation MLlib, MLflow, promotion du modèle | `spark/jobs/gold_build.py`, `spark/jobs/cube_query.py`, `spark/jobs/train_model.py` |
| **Membre 3** — *Nom* | Orchestration, Visualisation & Gouvernance | DAG Airflow (pipeline + rejeu Kappa), Superset, Grafana, scoring temps réel, catalogue, rôles, RGPD | `airflow/dags/`, `superset/`, `grafana/`, `spark/jobs/realtime_monitor.py`, `governance/`, `docs/rgpd.md` |

## Travail commun
Choix Kappa, schéma d'architecture, tests de bout en bout, rapport et soutenance.
