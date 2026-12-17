#!/bin/sh
# Attend Kafka Connect puis enregistre le connecteur Debezium.
# Réessaie tant que le connecteur n'apparaît pas réellement dans Kafka Connect.
URL=http://kafka-connect:8083/connectors
for i in $(seq 1 60); do
  if curl -s "$URL" | grep -q bank-cdc; then
    echo "Connecteur bank-cdc présent"; exit 0
  fi
  CODE=$(curl -s -o /tmp/resp.txt -w "%{http_code}" -X POST -H "Content-Type: application/json" \
         --data @/connect/bank-cdc.json "$URL")
  echo "Tentative $i : HTTP $CODE $(cat /tmp/resp.txt 2>/dev/null | head -c 200)"
  if [ "$CODE" = "201" ] || [ "$CODE" = "409" ]; then
    sleep 3
    curl -s "$URL" | grep -q bank-cdc && { echo "Connecteur bank-cdc enregistré"; exit 0; }
  fi
  sleep 5
done
echo "ECHEC : connecteur non enregistré après 60 tentatives"; exit 1
