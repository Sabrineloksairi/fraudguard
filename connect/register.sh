#!/bin/sh
# Attend Kafka Connect puis enregistre le connecteur Debezium (idempotent)
until curl -s -o /dev/null http://kafka-connect:8083/connectors; do
  echo "Attente de Kafka Connect..."; sleep 5
done
if curl -s http://kafka-connect:8083/connectors | grep -q bank-cdc; then
  echo "Connecteur bank-cdc déjà présent"; exit 0
fi
curl -s -X POST -H "Content-Type: application/json" \
     --data @/connect/bank-cdc.json http://kafka-connect:8083/connectors
echo; echo "Connecteur bank-cdc enregistré"
