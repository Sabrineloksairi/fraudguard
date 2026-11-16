# Architecture FraudGuard

## Schéma (composants, flux, couches)

```mermaid
flowchart LR
  subgraph SRC[Sources]
    PG[(PostgreSQL bank<br/>clients, marchands)]
    GEN[Simulateur<br/>transactions carte]
  end
  subgraph ING[Ingestion]
    DBZ[Kafka Connect<br/>+ Debezium CDC]
    K[[Apache Kafka<br/>journal 30 j]]
  end
  subgraph LH[Lakehouse Delta Lake — médaillon]
    B[(Bronze<br/>brut + métadonnées)]
    GE{{Great Expectations}}
    S[(Silver<br/>typé, dédupliqué,<br/>pseudonymisé)]
    G[(Gold<br/>features, cube, KPI)]
  end
  subgraph ML[ML / MLOps]
    MLL[Spark MLlib<br/>LR / RF / GBT]
    MLF[MLflow<br/>tracking + registry]
  end
  subgraph SERV[Couche de service]
    SP[(PostgreSQL serving<br/>gold / monitoring / governance)]
  end
  RT[Spark Streaming<br/>scoring temps réel]
  SUP[Superset<br/>dashboard métier]
  GRA[Grafana<br/>monitoring temps réel]
  AF((Airflow DAG))

  PG -- WAL --> DBZ --> K
  GEN --> K
  K -- Structured Streaming --> B --> GE --> S --> G
  G --> MLL --> MLF
  G --> SP
  K --> RT --> SP
  SP --> SUP
  SP --> GRA
  AF -. orchestre .-> S & G & MLL
```

## Choix : architecture **Kappa**

| Critère | Justification pour la détection de fraude |
|---|---|
| Données nativement événementielles | Une transaction carte EST un événement ; le référentiel client arrive lui aussi en flux (CDC). |
| Une seule logique métier | Les features (vélocité, distance, ratio au panier moyen) sont calculées par le même code Spark Structured Streaming pour l'historique et le temps réel → pas de divergence batch/speed (le principal risque de Lambda). |
| Retraitement | Un changement de logique (ex. fenêtre de vélocité 1 h → 30 min) se fait en **rejouant le journal Kafka** (DAG `fraudguard_kappa_replay`), pas en maintenant un second code batch. |
| Latence | Alertes en ~5-10 s (micro-lots de 5 s). |

**Limites assumées**
- La profondeur de rejeu est bornée par la rétention Kafka (30 jours ici) ; au-delà il faudrait un tiered storage ou réamorcer depuis Bronze.
- Le rejeu complet a un coût (temps de calcul proportionnel au journal).
- Le scoring temps réel utilise des règles explicables ; le modèle MLlib (features à fenêtres longues) est appliqué en micro-batch horaire. Évolution : feature store en ligne (état Spark / Redis).
- Les labels de fraude sont connus immédiatement dans la simulation ; en réalité ils arrivent avec retard (contestations).

## Couches du médaillon

| Couche | Contenu | Garanties |
|---|---|---|
| Bronze | `raw_value` JSON, topic, partition, offset, `kafka_ts`, `ingestion_ts`, `source` | sans perte, append-only, partitionné par date d'ingestion |
| Silver | transactions typées ; référentiels clients/marchands (CDC appliqué) ; quarantaine | GE à l'entrée, dédup + MERGE idempotent, pseudonymisation, minimisation |
| Gold | `fraud_features`, `customer_profile`, `cube_fraud`, `kpi_daily`, `fraud_scenarios`, `fraud_scores` | orienté métier, exporté vers Postgres pour la BI |
