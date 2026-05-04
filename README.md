# 💱 Forex Pipeline — Suivi des taux de change multi-devises

> **Projet Final IPSSI — Apache Airflow**

Pipeline d'orchestration complet pour l'ingestion, le stockage, le contrôle qualité et l'analyse des taux de change multi-devises, avec export automatique vers un data lake MinIO et dashboards Metabase.

---

## 🏗️ Architecture

```
TP_Final/
├── dags/
│   └── forex_pipeline.py           # DAG principal (TaskFlow API, 6 tâches)
├── plugins/
│   └── __init__.py
├── logs/                            # Logs Airflow (auto-générés, ignorés par git donc à créer avant de lancer le projet)
├── config/                          # Configuration Airflow (extensible)
├── docker-compose.yaml              # Stack complète (fichier de travail local)
├── docker-compose.exemple.yaml      # Template git-safe (credentials anonymisés)
├── .env                             # Variables locales (ignoré par git)
├── .env.exemple                     # Template git-safe des variables
├── init_db.sql                      # Schéma PostgreSQL — 5 tables + 2 vues
├── init_metabase_db.sh              # Création de la base metabase au démarrage
└── README.md                        # Ce fichier
```

### Services Docker

| Service            | Port(s)       | Rôle                                          |
|--------------------|---------------|-----------------------------------------------|
| PostgreSQL 15      | `5432`        | Métadonnées Airflow + schéma forex            |
| Airflow Webserver  | `8080`        | Interface web — http://localhost:8080         |
| Airflow Scheduler  | —             | Orchestration des DAGs                        |
| MinIO              | `9000` `9001` | Object storage S3 — http://localhost:9001     |
| Metabase           | `3000`        | Dashboards BI — http://localhost:3000         |

---

## 🚀 Démarrage rapide

### Prérequis

- Docker Desktop ≥ 4.0
- docker compose v2+
- 4 Go de RAM disponibles

### Configuration

```bash
# 1. Copier les templates et renseigner vos valeurs
cp .env.exemple .env
cp docker-compose.exemple.yaml docker-compose.yaml

# 2. Générer une clé Fernet valide (obligatoire)
python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
# → Coller la valeur dans docker-compose.yaml à la place de FERNET_KEY
```

### Lancement

```bash
# Démarrer toute la stack
docker compose up -d

# Suivre l'initialisation (~2-3 minutes)
docker compose logs -f airflow-init
```

### Accès aux interfaces

| Interface       | URL                      | Credentials par défaut  |
|-----------------|--------------------------|-------------------------|
| Airflow         | http://localhost:8080    | définis dans `.env`     |
| MinIO Console   | http://localhost:9001    | définis dans `.env`     |
| Metabase        | http://localhost:3000    | à configurer au 1er run |
| PostgreSQL      | `localhost:5432`         | définis dans `.env`     |

### Déclencher le pipeline

1. Ouvrir http://localhost:8080
2. Activer le DAG `forex_pipeline`
3. Cliquer sur **▶ Trigger DAG**
4. Visualiser le **Graph View** de l'exécution

---

## 🔄 Description du pipeline

Le DAG `forex_pipeline` utilise la **TaskFlow API** (`@dag`, `@task`) et orchestre 6 tâches en séquence :

```
fetch_raw_rates
      ↓
transform_rates
      ↓
quality_check_and_load
      ↓
detect_alerts
      ↓
write_execution_log
      ↓
export_to_minio
```

### Tâche 1 — `fetch_raw_rates`
Interroge l'API Frankfurter (`GET /latest?from=EUR&to=USD,GBP,JPY,CHF,CAD,AUD`) et stocke la réponse JSON brute dans `forex.raw_exchange_rates`.
Timeout : 2 min | Retries : 3 (backoff exponentiel : 1min -> 2min -> 4min -> échec de la task)

### Tâche 2 — `transform_rates`
Normalise le JSON en lignes structurées : 1 ligne par paire devise (base → cible) et par date.
Timeout : 1 min

### Tâche 3 — `quality_check_and_load`
Contrôle qualité sur 5 dimensions avant insertion :

| Dimension  | Contrôle effectué                                          |
|------------|------------------------------------------------------------|
| Structure  | Présence des 4 champs obligatoires                         |
| Complétude | Aucun champ obligatoire nul                                |
| Cohérence  | Taux > 0 et < 1 000 000                                    |
| Fraîcheur  | Date dans la fenêtre `FOREX_FRESHNESS_HOURS` (défaut 25h)  |
| Unicité    | Pas de doublon `(base, cible, date)` en base               |

- ✅ Lignes valides → `forex.exchange_rates`
- ❌ Lignes invalides → `forex.exchange_rates_cemetery` (motif de rejet tracé)

Timeout : 5 min

### Tâche 4 — `detect_alerts`
Compare les taux du jour avec la précédente exécution. Si la variation dépasse `FOREX_ALERT_THRESHOLD` (défaut 0,5 %), une alerte est enregistrée dans `forex.exchange_rate_alerts`.

Le seuil à 0,5 % est calibré sur les paires majeures qui bougent habituellement de 0,1 à 0,3 %/jour — il filtre le bruit quotidien tout en capturant les chocs significatifs.

Timeout : 3 min

### Tâche 5 — `write_execution_log`
Journalise le bilan complet du run dans `forex.pipeline_logs` : statut, lignes reçues / valides / rejetées / insérées, alertes déclenchées.
Timeout : 1 min

### Tâche 6 — `export_to_minio`
Exporte les données du jour vers le bucket `forex-data` sur MinIO en 3 fichiers CSV organisés par date :

```
forex-data/
├── exchange_rates/YYYY-MM-DD.csv
├── alerts/YYYY-MM-DD.csv
└── pipeline_logs/YYYY-MM-DD.csv
```

Timeout : 3 min | Retries : 2

---

## 🗄️ Schéma de base de données

### Tables

| Table                           | Description                                       |
|---------------------------------|---------------------------------------------------|
| `forex.raw_exchange_rates`      | Réponses brutes API (JSONB + horodatage)          |
| `forex.exchange_rates`          | Données validées — UNIQUE (base, cible, date)     |
| `forex.exchange_rates_cemetery` | Lignes invalides rejetées + motif                 |
| `forex.exchange_rate_alerts`    | Variations anormales + écart en %                 |
| `forex.pipeline_logs`           | Journal d'exécution (1 entrée par run)            |

### Vues analytiques

| Vue                        | Description                                              |
|----------------------------|----------------------------------------------------------|
| `forex.v_latest_rates`     | Derniers taux connus par paire + ancienneté en jours     |
| `forex.v_rolling_7d_stats` | Moyenne, min, max, volatilité sur 7 exécutions glissantes|

### Requêtes utiles

```sql
-- Tableau de bord temps réel
SELECT * FROM forex.v_latest_rates;

-- Volatilité 7 jours
SELECT * FROM forex.v_rolling_7d_stats ORDER BY target_currency, rate_date DESC;

-- Alertes déclenchées
SELECT base_currency, target_currency, previous_rate, current_rate,
       variation_pct || '%' AS ecart, rate_date
FROM forex.exchange_rate_alerts
ORDER BY detected_at DESC;

-- Bilan des exécutions
SELECT * FROM forex.pipeline_logs ORDER BY logged_at DESC;
```

### Connexion directe (DBeaver / psql)

```bash
docker exec -it forex_postgres psql -U <POSTGRES_USER> -d <POSTGRES_DB>
```

---

## ⚙️ Variables Airflow configurables

Modifiables via **Admin → Variables** dans l'UI Airflow, ou via `.env`.

| Variable                | Description                               | Défaut                    |
|-------------------------|-------------------------------------------|---------------------------|
| `FOREX_BASE_CURRENCY`   | Devise de référence                       | `EUR`                     |
| `FOREX_CURRENCIES`      | Devises cibles (séparées par virgule)     | `USD,GBP,JPY,CHF,CAD,AUD` |
| `FOREX_ALERT_THRESHOLD` | Seuil d'alerte en décimal (0.005 = 0.5%) | `0.005`                   |
| `FOREX_FRESHNESS_HOURS` | Fenêtre de fraîcheur en heures            | `25`                      |
| `MINIO_ENDPOINT`        | Endpoint MinIO interne                    | `http://minio:9000`       |
| `MINIO_ACCESS_KEY`      | Identifiant MinIO                         | défini dans `.env`        |
| `MINIO_SECRET_KEY`      | Mot de passe MinIO                        | défini dans `.env`        |
| `MINIO_BUCKET`          | Nom du bucket cible                       | `forex-data`              |

---

## 🪣 MinIO — Data Lake

MinIO expose une API S3-compatible accessible depuis les conteneurs Airflow via `boto3`.

- **Console web** : http://localhost:9001
- **Bucket** : `forex-data` (créé automatiquement au démarrage)
- Les exports sont déclenchés automatiquement par la tâche `export_to_minio` après chaque run

---

## 📊 Metabase — Dashboards

Metabase se connecte directement au schéma `forex` de PostgreSQL.

**Configuration au premier démarrage** (http://localhost:3000) :

1. Créer le compte admin
2. Ajouter une source de données → PostgreSQL
   - Host : `postgres`, Port : `5432`
   - Database : valeur de `POSTGRES_DB`
   - User / Password : valeurs de `POSTGRES_USER` / `POSTGRES_PASSWORD`
3. Sélectionner le schéma `forex`

Les vues `v_latest_rates` et `v_rolling_7d_stats` sont directement exploitables pour créer tableaux d'alertes et bilans de pipeline.

---

## 🛡️ Robustesse & Idempotence

- **Retries** : 3 tentatives avec backoff exponentiel (instabilités réseau)
- **Timeouts** : calibrés par tâche (2 min API → 5 min QC → 10 min max)
- **Idempotence** : contrainte `UNIQUE (base_currency, target_currency, rate_date)` + `ON CONFLICT DO NOTHING`
- **Fraîcheur 25h** : couvre les week-ends (Frankfurter retourne le dernier cours ouvré)
- **Fallback connexion** : si `postgres_forex` n'est pas enregistré dans Airflow, le DAG bascule automatiquement sur les variables d'environnement Docker

---

## 🔴 Tester les points de rupture

| Modification                              | Effet observé                               | Où modifier          |
|-------------------------------------------|---------------------------------------------|----------------------|
| `FOREX_BASE_CURRENCY = XYZ`              | API retourne 404 → fetch échoue             | Admin → Variables    |
| `FOREX_CURRENCIES = AAA,BBB`             | Devises inconnues → transform échoue        | Admin → Variables    |
| `postgres_forex` mal configuré            | Tâches 3-4-5-6 échouent en cascade         | Admin → Connections  |
| `docker stop forex_minio`                 | Seul `export_to_minio` échoue               | Terminal             |

---

## 📦 Gestion de la stack

```bash
# Démarrer
docker compose up -d

# Arrêter (données conservées)
docker compose down

# Reset complet (supprime volumes et données)
docker compose down -v

# Redémarrer un seul service
docker compose restart airflow-scheduler

# Voir les logs d'un service
docker compose logs -f airflow-init
```

---

## 🌐 Références

- [Apache Airflow Documentation](https://airflow.apache.org/docs/)
- [Frankfurter API](https://api.frankfurter.app)
- [TaskFlow API Guide](https://airflow.apache.org/docs/apache-airflow/stable/tutorial/taskflow.html)
- [MinIO Documentation](https://min.io/docs/)
- [Metabase Documentation](https://www.metabase.com/docs/)
