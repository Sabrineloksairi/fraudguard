-- =====================================================================
-- Requêtes des graphiques du dashboard métier Superset « FraudGuard — Pilotage fraude »
-- (SQL Lab > coller la requête > « Save dataset » puis créer le graphique indiqué)
-- =====================================================================

-- 1. [Big Number + tendance] Taux de fraude quotidien (%)
SELECT tx_date, fraud_rate_pct, fraud_amount, tx_count FROM gold.kpi_daily ORDER BY tx_date;

-- 2. [Bar chart] Taux de fraude par canal
SELECT channel, tx_count, fraud_count, fraud_rate_pct
FROM gold.cube_fraud
WHERE tx_date IS NULL AND mcc_category IS NULL AND customer_city IS NULL AND channel IS NOT NULL;

-- 3. [Heatmap] Canal x catégorie marchand (taux de fraude)
SELECT channel, mcc_category, fraud_rate_pct, tx_count
FROM gold.cube_fraud
WHERE tx_date IS NULL AND customer_city IS NULL AND channel IS NOT NULL AND mcc_category IS NOT NULL;

-- 4. [Bar chart horizontal] Montant fraudé par ville
SELECT customer_city, fraud_amount, fraud_count, fraud_rate_pct
FROM gold.cube_fraud
WHERE tx_date IS NULL AND channel IS NULL AND mcc_category IS NULL AND customer_city IS NOT NULL
ORDER BY fraud_amount DESC;

-- 5. [Pie chart] Répartition des fraudes par scénario
SELECT fraud_scenario, SUM(tx_count) AS fraudes, SUM(amount) AS montant
FROM gold.fraud_scenarios GROUP BY fraud_scenario;

-- 6. [Table] File d'investigation : transactions les plus suspectes (modèle ML)
SELECT event_ts, transaction_id, left(customer_pid, 12) AS client_pseudo, amount, channel, country,
       mcc_category, fraud_probability, predicted, is_fraud
FROM gold.fraud_scores ORDER BY fraud_probability DESC LIMIT 200;

-- 7. [Table] Performance des modèles (dernier entraînement)
SELECT model_name, metric, ROUND(value::numeric, 4) AS value, promoted
FROM monitoring.ml_metrics
WHERE run_ts = (SELECT max(run_ts) FROM monitoring.ml_metrics)
  AND metric IN ('auc_pr', 'auc_roc', 'precision', 'recall', 'f1');

-- 8. [Table] Catalogue de données (gouvernance)
SELECT dataset, owner, classification, pii, retention_days, row_count, delta_version, lineage
FROM governance.data_catalog ORDER BY dataset;
