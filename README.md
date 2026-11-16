# FraudGuard — Détection de fraude bancaire en temps réel

Plateforme décisionnelle Big Data de bout en bout : **ingestion en flux (Kafka + Debezium CDC) →
lakehouse Delta Lake en médaillon (Bronze/Silver/Gold) → qualité Great Expectations → cube Spark SQL →
modèles Spark MLlib suivis dans MLflow → orchestration Airflow → dashboard Superset + monitoring Grafana →
gouvernance (catalogue, sécurité, RGPD)**. Architecture **Kappa**.

**Problème métier** : une banque marocaine veut détecter les transactions frauduleuses par carte
(card testing, prise de contrôle de compte, skimming) le plus tôt possible et piloter le risque
(taux de fraude, montant fraudé, canaux et catégories à risque).

**Question prédictive** : *cette transaction est-elle frauduleuse ?* (classification binaire, ~1,5 % de positifs).
**Indicateurs de décision** : taux et montant de fraude par jour / canal / catégorie / ville, alertes temps réel,
précision/rappel du modèle, latence de détection.

Voir [`docs/architecture.md`](docs/architecture.md) et [`docs/rgpd.md`](docs/rgpd.md).

---

## Stack
| Volet | Outil | Où |
|---|---|---|
| Source relationnelle + CDC | PostgreSQL 16 + Debezium 2.7 (Kafka Connect) | `postgres/`, `connect/` |
| Flux | Apache Kafka 3.8 (KRaft) + Kafka UI | `docker-compose.yml` |
| Données | Simulateur réaliste (5 000 clients, 800 marchands, 500 k transactions + 20 tx/s en live) | `generator/` |
| Lakehouse | Delta Lake 3.2 sur Spark 3.5 (Structured Streaming) | `spark/jobs/` |
| Qualité | Great Expectations 0.18 + quarantaine | `quality/expectations.py` |
| Analytics | Cube `GROUP BY CUBE` en Spark SQL | `gold_build.py`, `cube_query.py` |
| ML | Spark MLlib : régression logistique, Random Forest, GBT | `train_model.py` |
| MLOps | Airflow 2.9 (2 DAG) + MLflow 2.16 (tracking + registry) | `airflow/dags/` |
| Restitution | Superset 4.0 (métier) + Grafana 11 (temps réel) | `superset/`, `grafana/` |
| Gouvernance | Catalogue YAML + Delta, rôles Postgres, pseudonymisation, rétention, effacement | `governance/` |

## Prérequis
- Docker Desktop avec **au moins 10 Go de RAM** alloués (Settings → Resources), ~15 Go de disque
- Ports libres : 3000, 5000, 5432, 8080, 8083, 8085, 8088, 29092
- Internet au premier lancement (images Docker + jars Spark depuis Maven Central)

## Démarrage (≈ 10-15 min la première fois)
```bash
git clone <votre-depot> fraudguard && cd fraudguard
cp .env.example .env
docker compose up -d --build
docker compose ps                  # tout doit être "running" / "healthy" (connect-init & airflow-init : "exited (0)")
docker compose logs -f generator   # attendre "Backfill terminé" puis "Mode live"
```

## Interfaces
| Service | URL | Identifiants |
|---|---|---|
| Airflow | http://localhost:8080 | admin / admin |
| MLflow | http://localhost:5000 | — |
| Superset | http://localhost:8088 | admin / admin |
| Grafana | http://localhost:3000 | admin / admin |
| Kafka UI | http://localhost:8085 | — |
| Kafka Connect (REST) | http://localhost:8083/connectors/bank-cdc/status | — |

## Démonstration de la chaîne complète
1. **Ingestion** — Kafka UI : topics `transactions`, `cdc.public.customers`, `cdc.public.merchants` se remplissent.
   Vérifier le connecteur : `curl localhost:8083/connectors/bank-cdc/status`.
2. **Bronze** — le service `spark-bronze` écrit en continu :
   `docker compose exec airflow-scheduler ls /data/lakehouse/bronze/transactions`
3. **Pipeline** — Airflow → DAG `fraudguard_pipeline` → *Trigger* (≈ 5-8 min) :
   `check_bronze → bronze_to_silver_with_great_expectations → build_gold → train_evaluate_promote_model → [cube, catalogue] → rgpd_retention`
4. **Qualité** — résultats GE : table `monitoring.dq_results`, fichiers `/data/quality/*.json`, lignes rejetées dans `silver/quarantine_transactions`.
5. **Cube Spark SQL** — `docker compose exec airflow-scheduler python /opt/fraudguard/spark/jobs/cube_query.py`
   (roll-up, slice, dice, drill-down). Requête libre : `... cube_query.py --sql "SELECT ..."`
6. **ML** — MLflow : expérience `fraudguard-fraud-detection`, 3 runs imbriqués, modèle `fraudguard-detector` alias `champion`.
7. **Temps réel** — Grafana → dossier FraudGuard → *Monitoring temps réel* (rafraîchi toutes les 5 s).
8. **Dashboard métier** — Superset (voir ci-dessous).
9. **Kappa / rejeu** — Admin → Variables : `logic_version = v2`, puis DAG `fraudguard_kappa_replay` → *Trigger* :
   le journal Kafka est rejoué depuis l'offset 0 avec le même code, Silver et Gold sont reconstruits avec la nouvelle logique.
10. **RGPD** — droit à l'effacement :
    `docker compose exec airflow-scheduler python /opt/fraudguard/governance/rgpd_erasure.py --customer-id 42`

## Superset : créer le dashboard (≈ 10 min)
1. La connexion `FraudGuard Serving` est créée au démarrage. Sinon : *Settings → Database Connections → + Database → PostgreSQL*,
   URI `postgresql+psycopg2://bi_reader:bi_reader_pwd@postgres:5432/serving`.
2. *SQL Lab* : coller chaque requête de [`superset/charts.sql`](superset/charts.sql) → *Save dataset*.
3. Créer les graphiques indiqués (Big Number, Bar, Heatmap, Pie, Table) → les ajouter au dashboard « FraudGuard — Pilotage fraude ».

## Test sans Docker (logique Spark uniquement)
```bash
pip install pyspark==3.5.3 delta-spark==3.2.1 great_expectations==0.18.21 mlflow==2.16.2 faker pyyaml "setuptools<70"
python tests/local_smoke.py --n 60000      # Bronze simulé -> Silver -> Gold -> ML -> cube -> catalogue
```

## Arborescence
```
├── docker-compose.yml          # 15 services
├── .env.example
├── docker/platform/            # image Airflow + Spark + Delta + GE + MLflow
├── postgres/init/              # bases bank / serving / airflow, rôles, publication CDC
├── connect/                    # connecteur Debezium
├── generator/                  # simulateur (fraudsim.py) + producteur Kafka (main.py)
├── spark/
│   ├── common.py               # session Spark Delta/Kafka, pseudonymisation, schémas
│   └── jobs/  bronze_ingest.py silver_transform.py gold_build.py train_model.py
│              realtime_monitor.py cube_query.py
├── quality/expectations.py     # suite Great Expectations + règles de quarantaine
├── airflow/dags/               # fraudguard_pipeline.py, fraudguard_kappa_replay.py
├── governance/                 # catalog.yaml, generate_catalog.py, rgpd_erasure.py, rgpd_retention.py
├── grafana/                    # datasource + dashboard provisionnés
├── superset/                   # init + requêtes des graphiques
├── docs/                       # architecture, RGPD
├── tests/local_smoke.py
└── CONTRIBUTIONS.md            # fiche de contribution individuelle
```

## Dépannage
| Symptôme | Solution |
|---|---|
| Conteneurs qui redémarrent / OOM | augmenter la RAM Docker ; `.env` : `BACKFILL_EVENTS=200000`, `SPARK_DRIVER_MEMORY=1g` |
| `check_bronze` échoue | `docker compose logs spark-bronze` (1er démarrage : téléchargement des jars ≈ 2 min) |
| Pas de topic `cdc.*` | `docker compose restart connect-init` puis `curl localhost:8083/connectors` |
| Grafana vide | les panneaux temps réel se remplissent après ~1 min de mode live ; ML/qualité après le 1er run du DAG |
| Tout réinitialiser | `docker compose down -v && docker compose up -d --build` |

## Limites
Voir `docs/architecture.md` : rejeu borné par la rétention Kafka, scoring temps réel à base de règles
(le modèle MLlib est appliqué en batch), labels immédiats dans la simulation, données synthétiques
(scores ML optimistes), exécution Spark en mode local (un cluster Spark/K8s serait utilisé en production).
