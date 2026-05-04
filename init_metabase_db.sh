#!/bin/bash
# ============================================================
# init_metabase_db.sh
# Crée la base de données "metabase" pour le conteneur Metabase.
# Exécuté automatiquement par PostgreSQL au premier démarrage
# via docker-entrypoint-initdb.d (après init_db.sql).
# ============================================================
set -e

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-EOSQL
    SELECT 'CREATE DATABASE metabase'
    WHERE NOT EXISTS (
        SELECT FROM pg_database WHERE datname = 'metabase'
    )\gexec
EOSQL

echo "✅ Base de données 'metabase' prête"
