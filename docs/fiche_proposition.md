# Fiche de proposition — FraudGuard

**1. Titre et problème métier** — FraudGuard : détection de fraude aux paiements par carte en temps réel.
Une banque doit bloquer les transactions frauduleuses (card testing, prise de contrôle de compte, skimming)
en quelques secondes et piloter son exposition au risque.

**2. Sources de données**
| Source | Nature | Volumétrie estimée | Accès |
|---|---|---|---|
| Transactions carte | événements JSON | 500 k historiques (30 j) + 20 tx/s en continu (~1,7 M/jour) | **flux** Kafka |
| Référentiel clients | table relationnelle (PII) | 5 000 lignes + mises à jour | **CDC** Debezium (PostgreSQL) |
| Référentiel marchands | table relationnelle | 800 lignes | **CDC** Debezium (PostgreSQL) |
Données réalistes générées par simulateur (scénarios de fraude, doublons, enregistrements invalides).

**3. Architecture : Kappa** — les données sont nativement événementielles ; une seule logique de calcul
(Spark Structured Streaming) pour l'historique et le temps réel ; retraitement par rejeu du journal Kafka
(rétention 30 jours). Médaillon Bronze/Silver/Gold sur Delta Lake.

**4. Question prédictive et indicateurs** — *La transaction est-elle frauduleuse ?* (classification binaire MLlib,
métrique principale AUC-PR). Indicateurs : taux et montant de fraude par jour / canal / catégorie / ville,
nombre d'alertes temps réel, précision et rappel, latence de détection.

**5. Données personnelles et RGPD** — nom, email, téléphone, IBAN, date de naissance, géolocalisation, appareil.
Mesures : minimisation en Silver, pseudonymisation SHA-256 salée, arrondi géographique, rôles à moindre privilège,
rétention automatisée, droit à l'effacement outillé, catalogue avec classification.

**6. Rôles et stack**
- Membre 1 — Ingestion, lakehouse, qualité : Kafka, Debezium, Delta Lake, Great Expectations
- Membre 2 — Analytics & ML : Spark SQL (cube), Spark MLlib, MLflow
- Membre 3 — Orchestration, visualisation, gouvernance : Airflow, Superset, Grafana, catalogue/RGPD
Tout tourne en local avec Docker Compose.
