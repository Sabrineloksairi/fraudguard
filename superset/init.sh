#!/bin/bash
# Initialisation Superset : base de métadonnées, admin, connexion à la couche de service
set -e
superset db upgrade
superset fab create-admin --username admin --password admin --firstname Admin \
  --lastname FG --email admin@fraudguard.local || true
superset init
# Connexion en LECTURE SEULE (rôle bi_reader) à la base serving (schémas gold / monitoring / governance)
superset set-database-uri -d "FraudGuard Serving" \
  -u "postgresql+psycopg2://bi_reader:${BI_READER_PASSWORD}@postgres:5432/serving" || \
  echo ">> Ajoutez la base manuellement : Settings > Database Connections (voir README)"
exec gunicorn --bind 0.0.0.0:8088 --workers 2 --timeout 120 "superset.app:create_app()"
