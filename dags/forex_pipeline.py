from __future__ import annotations

import json
import logging
import os
from datetime import timedelta, datetime

import pendulum
import requests

from airflow.decorators import dag, task
from airflow.models import Variable
from airflow.providers.postgres.hooks.postgres import PostgresHook

# ─── Constantes & valeurs par défaut ─────────────────────────────────────────
CONN_ID                  = "postgres_forex"      # Connection ID Airflow → PostgreSQL
DEFAULT_BASE_CURRENCY    = "EUR"
DEFAULT_CURRENCIES       = "USD,GBP,JPY,CHF,CAD,AUD"
DEFAULT_ALERT_THRESHOLD  = "0.025"               # 0.5 % de variation déclencheur d'alerte
DEFAULT_FRESHNESS_HOURS  = "120"                  # Données valides si < 25h (couvre week-ends)

log = logging.getLogger(__name__)


def get_postgres_hook() -> PostgresHook:
    """
    Retourne un PostgresHook en essayant d'abord le Connection ID Airflow,
    puis en construisant la connexion depuis les variables d'environnement
    (fallback robuste si la connexion n'a pas encore été créée dans l'UI).
    """
    from airflow.exceptions import AirflowNotFoundException
    from airflow.models.connection import Connection as AirflowConnection

    try:
        # Tentative 1 : Connection ID enregistré dans Airflow (UI ou CLI)
        hook = PostgresHook(postgres_conn_id=CONN_ID)
        hook.get_conn()  # Force la résolution — lève une exception si absent
        return hook
    except Exception:
        log.warning(
            "Connection ID '%s' introuvable dans Airflow — "
            "fallback sur variables d'environnement Docker.", CONN_ID
        )
        # Tentative 2 : construction directe depuis les env vars Docker Compose
        conn = AirflowConnection(
            conn_id=CONN_ID,
            conn_type="postgres",
            host=os.getenv("POSTGRES_HOST",     "postgres"),
            schema=os.getenv("POSTGRES_DB",     "airflow"),
            login=os.getenv("POSTGRES_USER",    "airflow"),
            password=os.getenv("POSTGRES_PASSWORD", "airflow"),
            port=int(os.getenv("POSTGRES_PORT", "5432")),
        )
        hook = PostgresHook(postgres_conn_id=CONN_ID)
        hook.connection = conn
        return hook


# ══════════════════════════════════════════════════════════════════════════════
#  DAG — forex_pipeline
# ══════════════════════════════════════════════════════════════════════════════
@dag(
    dag_id="forex_pipeline",
    description="Pipeline de suivi des taux de change multi-devises via l'API Frankfurter",
    schedule="@daily",
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    catchup=False,
    tags=["forex", "ipssi", "data-engineering"],
    # ── Paramètres par défaut communs à toutes les tâches ──────────────────
    default_args={
        "owner": "ipssi",
        "retries": 3,                              # 3 tentatives avant échec
        "retry_delay": timedelta(minutes=5),        # Pause entre retries
        "retry_exponential_backoff": True,          # Backoff exponentiel (5, 10, 20 min)
        "execution_timeout": timedelta(minutes=10), # Timeout global par tâche
        "email_on_failure": False,
        "email_on_retry": False,
    },
    doc_md="""
    # 💱 Forex Pipeline

    Pipeline complet d'ingestion et d'analyse des taux de change multi-devises.

    ## Étapes du pipeline
    1. **fetch_raw_rates** — Appel API Frankfurter, stockage JSON brut en base
    2. **transform_rates** — Transformation en lignes structurées (1 ligne/paire/date)
    3. **quality_check_and_load** — Contrôle qualité 5 dimensions, chargement ou rejet
    4. **detect_alerts** — Détection des variations > seuil → table d'alertes
    5. **write_execution_log** — Journal d'exécution complet

    ## Variables Airflow configurables
    | Variable                | Description                              | Défaut     |
    |-------------------------|------------------------------------------|------------|
    | `FOREX_BASE_CURRENCY`   | Devise de référence                      | `EUR`      |
    | `FOREX_CURRENCIES`      | Devises cibles (virgule)                 | `USD,GBP,JPY,CHF,CAD,AUD` |
    | `FOREX_ALERT_THRESHOLD` | Seuil d'alerte (décimal, ex: 0.005=0.5%) | `0.025`    |
    | `FOREX_FRESHNESS_HOURS` | Fenêtre de fraîcheur en heures           | `120`       |

    ## Robustesse
    - Retries = 3 avec backoff exponentiel (adapté aux instabilités réseau)
    - Timeout = 2 min pour l'appel API, 10 min max par tâche
    - Pipeline idempotent : `ON CONFLICT DO NOTHING` + contrainte UNIQUE
    - Contrôle de fraîcheur = 12h pour couvrir les week-ends (marchés fermés)
    """,
)
def forex_pipeline():
    """DAG principal — Suivi des taux de change multi-devises."""

    # ══════════════════════════════════════════════════════════════════════════
    # TÂCHE 1 — fetch_raw_rates
    # Interroge l'API Frankfurter et stocke la réponse brute dans raw_exchange_rates
    # ══════════════════════════════════════════════════════════════════════════
    @task(
        task_id="fetch_raw_rates",
        execution_timeout=timedelta(minutes=2),
        retries=3,
        retry_delay=timedelta(minutes=1),
        doc_md="Appel API Frankfurter → stockage JSON brut dans `forex.raw_exchange_rates`.",
    )
    def fetch_raw_rates() -> dict:
        """
        Interroge l'API Frankfurter pour les derniers taux de change
        et stocke la réponse brute avec horodatage dans raw_exchange_rates.

        Variables Airflow utilisées :
            FOREX_BASE_CURRENCY : devise de référence (défaut EUR)
            FOREX_CURRENCIES    : devises cibles séparées par virgule

        Returns:
            dict: Réponse brute de l'API {base, date, rates: {currency: rate}}

        Raises:
            requests.HTTPError: Si l'API retourne un code d'erreur HTTP
            requests.Timeout:   Si l'API ne répond pas dans les 30 secondes
        """
        base       = Variable.get("FOREX_BASE_CURRENCY", default_var=DEFAULT_BASE_CURRENCY)
        currencies = Variable.get("FOREX_CURRENCIES",    default_var=DEFAULT_CURRENCIES)

        url = f"https://api.frankfurter.app/latest?from={base}&to={currencies}"
        log.info("📡 Appel API Frankfurter : %s", url)

        response = requests.get(url, timeout=30)
        response.raise_for_status()
        raw_data: dict = response.json()

        n_rates = len(raw_data.get("rates", {}))
        log.info(
            "✅ Réponse reçue — base: %s | date: %s | %d paires de devises",
            raw_data.get("base"),
            raw_data.get("date"),
            n_rates,
        )

        # Stockage de la réponse brute avec horodatage
        hook = get_postgres_hook()
        hook.run(
            """
            INSERT INTO forex.raw_exchange_rates
                (base_currency, raw_response, ingestion_timestamp)
            VALUES (%s, %s, NOW())
            """,
            parameters=[raw_data["base"], json.dumps(raw_data)],
        )
        log.info("💾 Réponse brute stockée dans forex.raw_exchange_rates")

        return raw_data

    # ══════════════════════════════════════════════════════════════════════════
    # TÂCHE 2 — transform_rates
    # Transforme la réponse brute en lignes structurées (1 ligne par paire/date)
    # ══════════════════════════════════════════════════════════════════════════
    @task(
        task_id="transform_rates",
        execution_timeout=timedelta(minutes=1),
        doc_md="Transformation de la réponse brute en lignes structurées (1 ligne par paire de devises).",
    )
    def transform_rates(raw_data: dict) -> list[dict]:
        """
        Transforme le JSON brut de l'API en une liste de lignes structurées,
        une ligne par paire (base → cible) et par date.

        Args:
            raw_data: Réponse brute de l'API Frankfurter

        Returns:
            list[dict]: Liste de dicts {base_currency, target_currency, rate, rate_date}
        """
        base      = raw_data.get("base", "")
        rate_date = raw_data.get("date", "")
        rates     = raw_data.get("rates", {})

        rows = [
            {
                "base_currency":   base,
                "target_currency": target,
                "rate":            rate,
                "rate_date":       rate_date,
            }
            for target, rate in rates.items()
        ]

        log.info(
            "🔄 Transformation terminée — %d lignes générées pour la date %s",
            len(rows), rate_date,
        )
        return rows

    # ══════════════════════════════════════════════════════════════════════════
    # TÂCHE 3 — quality_check_and_load
    # Contrôle qualité sur 5 dimensions + chargement des lignes valides/invalides
    # ══════════════════════════════════════════════════════════════════════════
    @task(
        task_id="quality_check_and_load",
        execution_timeout=timedelta(minutes=5),
        doc_md="""
        Contrôle qualité sur 5 dimensions :
        - **Structure**   : présence de tous les champs attendus
        - **Complétude**  : champs obligatoires non nuls
        - **Cohérence**   : taux dans une plage réaliste (>0 et <1 000 000)
        - **Fraîcheur**   : date dans la fenêtre configurable (FOREX_FRESHNESS_HOURS)
        - **Unicité**     : absence de doublon en base (base+target+date)

        ✅ Lignes valides  → `forex.exchange_rates`
        ❌ Lignes invalides → `forex.exchange_rates_cemetery` (avec motif de rejet)
        """,
    )
    def quality_check_and_load(rows: list[dict]) -> dict:
        """
        Valide chaque ligne sur 5 dimensions et charge les données en base.

        Args:
            rows: Liste de lignes transformées issues de transform_rates

        Returns:
            dict: Statistiques d'exécution {total, valid, rejected, inserted, rate_date}
        """
        freshness_hours  = float(Variable.get("FOREX_FRESHNESS_HOURS", default_var=DEFAULT_FRESHNESS_HOURS))
        hook             = get_postgres_hook()
        expected_fields  = {"base_currency", "target_currency", "rate", "rate_date"}
        cutoff_date      = (datetime.utcnow() - timedelta(hours=freshness_hours)).date()

        valid_rows: list[dict]   = []
        invalid_rows: list[dict] = []

        for row in rows:
            errors: list[str] = []

            # ── Dimension 1 : STRUCTURE ──────────────────────────────────────
            missing = expected_fields - row.keys()
            if missing:
                errors.append(f"structure:champs_manquants={','.join(missing)}")

            # ── Dimension 2 : COMPLÉTUDE ─────────────────────────────────────
            if not row.get("base_currency"):
                errors.append("completude:devise_base_nulle")
            if not row.get("target_currency"):
                errors.append("completude:devise_cible_nulle")
            if row.get("rate") is None:
                errors.append("completude:taux_nul")
            if not row.get("rate_date"):
                errors.append("completude:date_nulle")

            # ── Dimension 3 : COHÉRENCE ──────────────────────────────────────
            rate_val = row.get("rate")
            if rate_val is not None:
                try:
                    r = float(rate_val)
                    if r <= 0:
                        errors.append(f"coherence:taux_non_positif={r}")
                    elif r > 1_000_000:
                        errors.append(f"coherence:taux_aberrant={r}")
                except (ValueError, TypeError):
                    errors.append(f"coherence:taux_non_numerique={rate_val}")

            # ── Dimension 4 : FRAÎCHEUR ──────────────────────────────────────
            rate_date_str = row.get("rate_date")
            if rate_date_str and not errors:
                try:
                    rate_date_obj = datetime.strptime(rate_date_str, "%Y-%m-%d").date()
                    if rate_date_obj < cutoff_date:
                        errors.append(
                            f"fraicheur:donnee_perimee"
                            f"(date={rate_date_str},cutoff={cutoff_date})"
                        )
                except ValueError:
                    errors.append(f"fraicheur:format_date_invalide={rate_date_str}")

            # ── Dimension 5 : UNICITÉ ────────────────────────────────────────
            # Vérification uniquement si aucune erreur structurelle en amont
            if not errors:
                existing = hook.get_first(
                    """
                    SELECT 1
                    FROM   forex.exchange_rates
                    WHERE  base_currency   = %s
                      AND  target_currency = %s
                      AND  rate_date       = %s
                    """,
                    parameters=[
                        row["base_currency"],
                        row["target_currency"],
                        row["rate_date"],
                    ],
                )
                if existing:
                    errors.append(
                        f"unicite:doublon_existant"
                        f"({row['base_currency']}/{row['target_currency']}@{row['rate_date']})"
                    )

            # ── Routage ──────────────────────────────────────────────────────
            if errors:
                row["rejection_reason"] = " | ".join(errors)
                invalid_rows.append(row)
                log.warning(
                    "❌ Rejet [%s/%s @ %s] : %s",
                    row.get("base_currency"),
                    row.get("target_currency"),
                    row.get("rate_date"),
                    row["rejection_reason"],
                )
            else:
                valid_rows.append(row)

        # ── Chargement des lignes valides ─────────────────────────────────
        for row in valid_rows:
            hook.run(
                """
                INSERT INTO forex.exchange_rates
                    (base_currency, target_currency, rate, rate_date, inserted_at)
                VALUES (%s, %s, %s, %s, NOW())
                ON CONFLICT (base_currency, target_currency, rate_date) DO NOTHING
                """,
                parameters=[
                    row["base_currency"],
                    row["target_currency"],
                    float(row["rate"]),
                    row["rate_date"],
                ],
            )

        # ── Chargement des lignes invalides (cimetière) ───────────────────
        for row in invalid_rows:
            hook.run(
                """
                INSERT INTO forex.exchange_rates_cemetery
                    (base_currency, target_currency, rate, rate_date, rejection_reason, rejected_at)
                VALUES (%s, %s, %s, %s, %s, NOW())
                """,
                parameters=[
                    row.get("base_currency"),
                    row.get("target_currency"),
                    row.get("rate"),
                    row.get("rate_date"),
                    row.get("rejection_reason"),
                ],
            )

        rate_date = rows[0]["rate_date"] if rows else ""
        log.info(
            "📊 QC terminé — total: %d | valides: %d | rejetées: %d | insérées: %d",
            len(rows), len(valid_rows), len(invalid_rows), len(valid_rows),
        )

        return {
            "total":     len(rows),
            "valid":     len(valid_rows),
            "rejected":  len(invalid_rows),
            "inserted":  len(valid_rows),
            "rate_date": rate_date,
        }

    # ══════════════════════════════════════════════════════════════════════════
    # TÂCHE 4 — detect_alerts
    # Détecte les variations > seuil entre la dernière et l'avant-dernière exécution
    # ══════════════════════════════════════════════════════════════════════════
    @task(
        task_id="detect_alerts",
        execution_timeout=timedelta(minutes=3),
        doc_md="""
        Compare les taux du jour avec ceux de la précédente exécution.
        Écrit une alerte dans `forex.exchange_rate_alerts` si la variation
        dépasse le seuil `FOREX_ALERT_THRESHOLD` (défaut = 0.5%).

        **Justification du seuil à 0.5 % :**
        Les marchés Forex enregistrent des mouvements quotidiens habituels
        de 0.1–0.3 % sur les paires majeures (EUR/USD, EUR/GBP).
        Un seuil à 0.5 % filtre le bruit tout en capturant les mouvements
        significatifs (chocs de politique monétaire, crises géopolitiques).
        """,
    )
    def detect_alerts(qc_stats: dict) -> int:
        """
        Détecte les variations de taux dépassant le seuil configurable.

        Args:
            qc_stats: Statistiques QC contenant notamment rate_date

        Returns:
            int: Nombre d'alertes déclenchées lors de cette exécution
        """
        threshold = float(Variable.get("FOREX_ALERT_THRESHOLD", default_var=DEFAULT_ALERT_THRESHOLD))
        rate_date = qc_stats.get("rate_date")

        if not rate_date:
            log.warning("⚠️  Pas de date disponible — détection d'alertes ignorée")
            return 0

        hook          = get_postgres_hook()
        alerts_count  = 0

        # Récupère tous les taux insérés pour la date du jour
        current_rates = hook.get_records(
            """
            SELECT base_currency, target_currency, rate
            FROM   forex.exchange_rates
            WHERE  rate_date = %s
            """,
            parameters=[rate_date],
        )

        for base, target, current_rate in current_rates:
            # Dernier taux connu AVANT la date du jour
            prev = hook.get_first(
                """
                SELECT rate, rate_date
                FROM   forex.exchange_rates
                WHERE  base_currency   = %s
                  AND  target_currency = %s
                  AND  rate_date       < %s
                ORDER BY rate_date DESC
                LIMIT 1
                """,
                parameters=[base, target, rate_date],
            )

            if not prev:
                log.info(
                    "ℹ️  %s/%s : première exécution, pas de comparaison possible",
                    base, target,
                )
                continue

            prev_rate  = float(prev[0])
            curr_rate  = float(current_rate)
            variation  = (
                abs(curr_rate - prev_rate) / prev_rate
                if prev_rate != 0 else 0.0
            )

            log.info(
                "🔍 %s/%s — précédent: %.6f | actuel: %.6f | variation: %.4f%%",
                base, target, prev_rate, curr_rate, variation * 100,
            )

            if variation > threshold:
                hook.run(
                    """
                    INSERT INTO forex.exchange_rate_alerts
                        (base_currency, target_currency,
                         previous_rate, current_rate,
                         variation_pct, rate_date, detected_at)
                    VALUES (%s, %s, %s, %s, %s, %s, NOW())
                    """,
                    parameters=[
                        base, target,
                        prev_rate, curr_rate,
                        round(variation * 100, 4),
                        rate_date,
                    ],
                )
                alerts_count += 1
                log.warning(
                    "🚨 ALERTE %s/%s — variation %.4f%% > seuil %.4f%%",
                    base, target, variation * 100, threshold * 100,
                )

        log.info("🔔 Détection terminée — %d alerte(s) enregistrée(s)", alerts_count)
        return alerts_count

    # ══════════════════════════════════════════════════════════════════════════
    # TÂCHE 5 — write_execution_log
    # Journalise le bilan complet de l'exécution dans pipeline_logs
    # ══════════════════════════════════════════════════════════════════════════
    @task(
        task_id="write_execution_log",
        execution_timeout=timedelta(minutes=1),
        doc_md="Écrit une entrée dans `forex.pipeline_logs` avec le bilan de l'exécution.",
    )
    def write_execution_log(qc_stats: dict, alert_count: int, **context) -> None:
        """
        Journalise l'exécution complète du pipeline.

        Args:
            qc_stats:    Statistiques retournées par quality_check_and_load
            alert_count: Nombre d'alertes déclenchées par detect_alerts
        """
        hook           = get_postgres_hook()
        execution_date = context["ds"]

        hook.run(
            """
            INSERT INTO forex.pipeline_logs
                (dag_id, execution_date, status,
                 rows_received, rows_valid, rows_rejected, rows_inserted,
                 alerts_triggered, logged_at)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, NOW())
            """,
            parameters=[
                "forex_pipeline",
                execution_date,
                "SUCCESS",
                qc_stats.get("total",    0),
                qc_stats.get("valid",    0),
                qc_stats.get("rejected", 0),
                qc_stats.get("inserted", 0),
                alert_count,
            ],
        )

        log.info(
            "📝 Log écrit — date: %s | status: SUCCESS | "
            "reçues: %d | valides: %d | rejetées: %d | insérées: %d | alertes: %d",
            execution_date,
            qc_stats.get("total",    0),
            qc_stats.get("valid",    0),
            qc_stats.get("rejected", 0),
            qc_stats.get("inserted", 0),
            alert_count,
        )

    # ══════════════════════════════════════════════════════════════════════════
    # TÂCHE 6 — export_to_minio
    # Exporte les tables forex vers MinIO (S3-compatible) en CSV
    # ══════════════════════════════════════════════════════════════════════════
    @task(
        task_id="export_to_minio",
        execution_timeout=timedelta(minutes=3),
        retries=2,
        retry_delay=timedelta(seconds=30),
        doc_md="Exporte les tables `exchange_rates`, `exchange_rate_alerts` et `pipeline_logs` vers MinIO en CSV.",
    )
    def export_to_minio(**context) -> dict:
        """
        Exporte les données PostgreSQL vers MinIO sous forme de fichiers CSV.

        Structure dans le bucket forex-data :
          exchange_rates/YYYY-MM-DD.csv
          alerts/YYYY-MM-DD.csv
          pipeline_logs/YYYY-MM-DD.csv

        Returns:
            dict: Résumé de l'export {bucket, files_uploaded, execution_date}
        """
        import io
        import csv
        import boto3
        from botocore.client import Config

        execution_date = context["ds"]

        # ── Paramètres MinIO via Variables Airflow ────────────────────────────
        endpoint    = Variable.get("MINIO_ENDPOINT",    default_var="http://minio:9000")
        access_key  = Variable.get("MINIO_ACCESS_KEY",  default_var="minioadmin")
        secret_key  = Variable.get("MINIO_SECRET_KEY",  default_var="minioadmin")
        bucket_name = Variable.get("MINIO_BUCKET",      default_var="forex-data")

        # ── Client boto3 S3-compatible ────────────────────────────────────────
        s3 = boto3.client(
            "s3",
            endpoint_url=endpoint,
            aws_access_key_id=access_key,
            aws_secret_access_key=secret_key,
            config=Config(signature_version="s3v4"),
            region_name="us-east-1",
        )

        hook = get_postgres_hook()
        files_uploaded = []

        # ── Helper : requête → CSV → MinIO ────────────────────────────────────
        def upload_table(query: str, params: list, folder: str, columns: list[str]) -> str:
            rows_data = hook.get_records(query, parameters=params)
            buf = io.StringIO()
            writer = csv.writer(buf)
            writer.writerow(columns)
            writer.writerows(rows_data)
            buf.seek(0)
            key = f"{folder}/{execution_date}.csv"
            s3.put_object(
                Bucket=bucket_name,
                Key=key,
                Body=buf.getvalue().encode("utf-8"),
                ContentType="text/csv",
            )
            log.info("📤 Exporté → s3://%s/%s (%d lignes)", bucket_name, key, len(rows_data))
            return key

        # ── Export 1 : exchange_rates ─────────────────────────────────────────
        files_uploaded.append(upload_table(
            query="""
                SELECT base_currency, target_currency, rate, rate_date,
                       inserted_at
                FROM   forex.exchange_rates
                WHERE  rate_date = %s
                ORDER  BY target_currency
            """,
            params=[execution_date],
            folder="exchange_rates",
            columns=["base_currency", "target_currency", "rate", "rate_date", "inserted_at"],
        ))

        # ── Export 2 : alertes ────────────────────────────────────────────────
        files_uploaded.append(upload_table(
            query="""
                SELECT base_currency, target_currency,
                       previous_rate, current_rate, variation_pct, rate_date,
                       detected_at
                FROM   forex.exchange_rate_alerts
                WHERE  rate_date = %s
                ORDER  BY variation_pct DESC
            """,
            params=[execution_date],
            folder="alerts",
            columns=["base_currency", "target_currency", "previous_rate",
                     "current_rate", "variation_pct", "rate_date", "detected_at"],
        ))

        # ── Export 3 : pipeline_logs ──────────────────────────────────────────
        files_uploaded.append(upload_table(
            query="""
                SELECT dag_id, execution_date, status,
                       rows_received, rows_valid, rows_rejected, rows_inserted,
                       alerts_triggered, logged_at
                FROM   forex.pipeline_logs
                WHERE  execution_date = %s
            """,
            params=[execution_date],
            folder="pipeline_logs",
            columns=["dag_id", "execution_date", "status", "rows_received",
                     "rows_valid", "rows_rejected", "rows_inserted",
                     "alerts_triggered", "logged_at"],
        ))

        log.info(
            "✅ Export MinIO terminé — bucket: %s | fichiers: %d | date: %s",
            bucket_name, len(files_uploaded), execution_date,
        )
        return {"bucket": bucket_name, "files_uploaded": files_uploaded, "execution_date": execution_date}

    # ══════════════════════════════════════════════════════════════════════════
    # ORCHESTRATION — Définition du graphe de dépendances
    # fetch_raw_rates → transform_rates → quality_check_and_load
    #                                              ↓           ↓
    #                                       detect_alerts      |
    #                                              ↓           ↓
    #                                       write_execution_log
    #                                              ↓
    #                                       export_to_minio
    # ══════════════════════════════════════════════════════════════════════════
    raw     = fetch_raw_rates()
    rows    = transform_rates(raw)
    qc      = quality_check_and_load(rows)
    alerts  = detect_alerts(qc)
    log_task = write_execution_log(qc, alerts)
    minio_task = export_to_minio()
    log_task >> minio_task


# ─── Instantiation du DAG ─────────────────────────────────────────────────────
forex_pipeline()
