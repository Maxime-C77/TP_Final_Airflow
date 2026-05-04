-- ============================================================
-- init_db.sql — Schéma de base de données Forex Pipeline
-- Projet Final IPSSI — Apache Airflow
-- Auteur : Maxime Cordier
-- ============================================================

-- Création du schéma forex
CREATE SCHEMA IF NOT EXISTS forex;

-- ============================================================
-- Table 1 : raw_exchange_rates
-- Stockage de la réponse brute de l'API avec horodatage d'ingestion
-- ============================================================
CREATE TABLE IF NOT EXISTS forex.raw_exchange_rates (
    id                  SERIAL          PRIMARY KEY,
    base_currency       VARCHAR(3)      NOT NULL,
    raw_response        JSONB           NOT NULL,
    ingestion_timestamp TIMESTAMPTZ     NOT NULL DEFAULT NOW()
);

COMMENT ON TABLE  forex.raw_exchange_rates                    IS 'Réponse brute de l''API Frankfurter avec horodatage d''ingestion';
COMMENT ON COLUMN forex.raw_exchange_rates.raw_response       IS 'Payload JSON complet retourné par l''API';
COMMENT ON COLUMN forex.raw_exchange_rates.ingestion_timestamp IS 'Timestamp UTC d''ingestion en base';

-- ============================================================
-- Table 2 : exchange_rates
-- Données transformées et validées — 1 ligne par paire et par date
-- Contrainte UNIQUE pour garantir l'idempotence du pipeline
-- ============================================================
CREATE TABLE IF NOT EXISTS forex.exchange_rates (
    id              SERIAL          PRIMARY KEY,
    base_currency   VARCHAR(3)      NOT NULL,
    target_currency VARCHAR(3)      NOT NULL,
    rate            NUMERIC(18, 6)  NOT NULL,
    rate_date       DATE            NOT NULL,
    inserted_at     TIMESTAMPTZ     NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_exchange_rates UNIQUE (base_currency, target_currency, rate_date)
);

COMMENT ON TABLE  forex.exchange_rates                     IS 'Taux de change structurés et validés — 1 ligne par paire/date';
COMMENT ON COLUMN forex.exchange_rates.rate                IS 'Taux de change (ex: 1 EUR = 1.08 USD → rate = 1.08)';
COMMENT ON CONSTRAINT uq_exchange_rates ON forex.exchange_rates IS 'Garantit l''idempotence — ON CONFLICT DO NOTHING';

-- Index pour les requêtes analytiques fréquentes
CREATE INDEX IF NOT EXISTS idx_exchange_rates_date
    ON forex.exchange_rates (rate_date DESC);

CREATE INDEX IF NOT EXISTS idx_exchange_rates_pair
    ON forex.exchange_rates (base_currency, target_currency);

-- ============================================================
-- Table 3 : exchange_rates_cemetery
-- Lignes rejetées par le contrôle qualité (cimetière)
-- ============================================================
CREATE TABLE IF NOT EXISTS forex.exchange_rates_cemetery (
    id               SERIAL          PRIMARY KEY,
    base_currency    VARCHAR(3),
    target_currency  VARCHAR(3),
    rate             NUMERIC(18, 6),
    rate_date        DATE,
    rejection_reason TEXT            NOT NULL,
    rejected_at      TIMESTAMPTZ     NOT NULL DEFAULT NOW()
);

COMMENT ON TABLE  forex.exchange_rates_cemetery                   IS 'Lignes invalides rejetées par le contrôle qualité';
COMMENT ON COLUMN forex.exchange_rates_cemetery.rejection_reason  IS 'Raisons de rejet détaillées, séparées par |';

-- ============================================================
-- Table 4 : exchange_rate_alerts
-- Alertes de variation de taux dépassant le seuil configurable
-- Colonnes : devise, taux précédent, taux actuel, écart (%)
-- ============================================================
CREATE TABLE IF NOT EXISTS forex.exchange_rate_alerts (
    id              SERIAL          PRIMARY KEY,
    base_currency   VARCHAR(3)      NOT NULL,
    target_currency VARCHAR(3)      NOT NULL,
    previous_rate   NUMERIC(18, 6)  NOT NULL,
    current_rate    NUMERIC(18, 6)  NOT NULL,
    variation_pct   NUMERIC(10, 4)  NOT NULL,
    rate_date       DATE            NOT NULL,
    detected_at     TIMESTAMPTZ     NOT NULL DEFAULT NOW()
);

COMMENT ON TABLE  forex.exchange_rate_alerts                IS 'Alertes pour les variations de taux dépassant le seuil configurable';
COMMENT ON COLUMN forex.exchange_rate_alerts.variation_pct  IS 'Variation absolue en % (ex: 1.5 = 1.5%)';

-- ============================================================
-- Table 5 : pipeline_logs
-- Journal d'exécution du pipeline — 1 entrée par run
-- ============================================================
CREATE TABLE IF NOT EXISTS forex.pipeline_logs (
    id               SERIAL          PRIMARY KEY,
    dag_id           VARCHAR(100)    NOT NULL,
    execution_date   DATE            NOT NULL,
    status           VARCHAR(20)     NOT NULL DEFAULT 'SUCCESS',
    rows_received    INTEGER         NOT NULL DEFAULT 0,
    rows_valid       INTEGER         NOT NULL DEFAULT 0,
    rows_rejected    INTEGER         NOT NULL DEFAULT 0,
    rows_inserted    INTEGER         NOT NULL DEFAULT 0,
    alerts_triggered INTEGER         NOT NULL DEFAULT 0,
    logged_at        TIMESTAMPTZ     NOT NULL DEFAULT NOW(),
    CONSTRAINT chk_pipeline_status CHECK (status IN ('SUCCESS', 'FAILURE', 'PARTIAL'))
);

COMMENT ON TABLE forex.pipeline_logs IS 'Journal d''exécution du pipeline — 1 entrée par exécution';

-- ============================================================
-- Vue 1 : v_latest_rates
-- Derniers taux connus par paire de devises
-- Utilité métier : tableau de bord des taux actuels, monitoring
-- ============================================================
CREATE OR REPLACE VIEW forex.v_latest_rates AS
SELECT
    er.base_currency,
    er.target_currency,
    er.rate,
    er.rate_date,
    er.inserted_at,
    (CURRENT_DATE - er.rate_date)  AS jours_depuis_mise_a_jour
FROM forex.exchange_rates er
WHERE er.rate_date = (
    SELECT MAX(er2.rate_date)
    FROM   forex.exchange_rates er2
    WHERE  er2.base_currency   = er.base_currency
      AND  er2.target_currency = er.target_currency
)
ORDER BY er.base_currency, er.target_currency;

COMMENT ON VIEW forex.v_latest_rates IS
    'Derniers taux connus par paire — tableau de bord temps réel';

-- ============================================================
-- Vue 2 : v_rolling_7d_stats
-- Statistiques glissantes sur 7 exécutions consécutives
-- Utilité métier : analyse de volatilité, tendance, détection d''anomalies
-- ============================================================
CREATE OR REPLACE VIEW forex.v_rolling_7d_stats AS
SELECT
    base_currency,
    target_currency,
    rate_date,
    rate                                                                  AS rate_du_jour,
    ROUND(AVG(rate)  OVER w, 6)                                           AS moyenne_7j,
    ROUND(MIN(rate)  OVER w, 6)                                           AS min_7j,
    ROUND(MAX(rate)  OVER w, 6)                                           AS max_7j,
    ROUND(
        (MAX(rate) OVER w - MIN(rate) OVER w)
        / NULLIF(AVG(rate) OVER w, 0) * 100, 4
    )                                                                      AS volatilite_7j_pct,
    ROUND(
        (rate - FIRST_VALUE(rate) OVER w)
        / NULLIF(FIRST_VALUE(rate) OVER w, 0) * 100, 4
    )                                                                      AS tendance_7j_pct
FROM forex.exchange_rates
WINDOW w AS (
    PARTITION BY base_currency, target_currency
    ORDER BY     rate_date
    ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
)
ORDER BY base_currency, target_currency, rate_date DESC;

COMMENT ON VIEW forex.v_rolling_7d_stats IS
    'Statistiques glissantes 7 jours — volatilité, min/max, tendance par paire';
