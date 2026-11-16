-- =====================================================================
-- Bases : bank (source OLTP, capturée en CDC), serving (couche de service
-- Gold + monitoring), airflow (métadonnées Airflow)
-- =====================================================================
CREATE DATABASE bank;
CREATE DATABASE serving;
CREATE DATABASE airflow;

CREATE USER airflow WITH PASSWORD 'airflow';
GRANT ALL PRIVILEGES ON DATABASE airflow TO airflow;
ALTER DATABASE airflow OWNER TO airflow;

-- ---------- Sécurité : rôles à moindre privilège ----------
-- debezium   : réplication logique + lecture seule sur la source
-- etl_writer : écrit dans la couche de service (Spark)
-- bi_reader  : lecture seule sur gold/monitoring/governance (Superset, Grafana)
CREATE ROLE debezium   WITH LOGIN REPLICATION PASSWORD 'debezium';
CREATE ROLE etl_writer WITH LOGIN PASSWORD 'etl_writer_pwd';
CREATE ROLE bi_reader  WITH LOGIN PASSWORD 'bi_reader_pwd';

-- =====================================================================
\connect bank
-- =====================================================================
CREATE TABLE customers (
    customer_id   INTEGER PRIMARY KEY,
    first_name    VARCHAR(60),
    last_name     VARCHAR(60),
    email         VARCHAR(120),
    phone         VARCHAR(30),
    iban          VARCHAR(34),
    birth_date    DATE,
    city          VARCHAR(60),
    home_lat      DOUBLE PRECISION,
    home_lon      DOUBLE PRECISION,
    segment       VARCHAR(20),          -- standard / premium / business / student
    consent_marketing BOOLEAN DEFAULT FALSE,
    created_at    TIMESTAMP DEFAULT now(),
    updated_at    TIMESTAMP DEFAULT now()
);
-- REPLICA IDENTITY FULL : l'ancien état est inclus dans les UPDATE/DELETE CDC
ALTER TABLE customers REPLICA IDENTITY FULL;

CREATE TABLE merchants (
    merchant_id   INTEGER PRIMARY KEY,
    name          VARCHAR(120),
    mcc_category  VARCHAR(40),          -- grocery, electronics, travel, ...
    city          VARCHAR(60),
    country       CHAR(2),
    risk_level    VARCHAR(10),          -- low / medium / high
    updated_at    TIMESTAMP DEFAULT now()
);
ALTER TABLE merchants REPLICA IDENTITY FULL;

GRANT SELECT ON customers, merchants TO debezium;
-- Publication créée par le superutilisateur (Debezium n'est pas propriétaire)
CREATE PUBLICATION dbz_publication FOR TABLE customers, merchants;

-- =====================================================================
\connect serving
-- =====================================================================
CREATE SCHEMA gold;
CREATE SCHEMA monitoring;
CREATE SCHEMA governance;

GRANT USAGE, CREATE ON SCHEMA gold, monitoring, governance TO etl_writer;
GRANT USAGE ON SCHEMA gold, monitoring, governance TO bi_reader;
ALTER DEFAULT PRIVILEGES FOR ROLE etl_writer IN SCHEMA gold       GRANT SELECT ON TABLES TO bi_reader;
ALTER DEFAULT PRIVILEGES FOR ROLE etl_writer IN SCHEMA monitoring GRANT SELECT ON TABLES TO bi_reader;
ALTER DEFAULT PRIVILEGES FOR ROLE etl_writer IN SCHEMA governance GRANT SELECT ON TABLES TO bi_reader;

-- Tables temps réel (pré-créées pour l'upsert)
CREATE TABLE monitoring.realtime_metrics (
    window_start   TIMESTAMP PRIMARY KEY,
    window_end     TIMESTAMP,
    tx_count       BIGINT,
    total_amount   DOUBLE PRECISION,
    avg_amount     DOUBLE PRECISION,
    alert_count    BIGINT,
    labeled_fraud  BIGINT,
    avg_latency_s  DOUBLE PRECISION,
    updated_at     TIMESTAMP DEFAULT now()
);
CREATE TABLE monitoring.realtime_alerts (
    transaction_id VARCHAR(64),
    event_ts       TIMESTAMP,
    customer_pid   VARCHAR(64),
    merchant_id    INTEGER,
    amount         DOUBLE PRECISION,
    channel        VARCHAR(10),
    country        CHAR(2),
    risk_score     DOUBLE PRECISION,
    reasons        TEXT,
    detected_at    TIMESTAMP DEFAULT now()
);
CREATE TABLE monitoring.dq_results (
    run_ts         TIMESTAMP,
    dataset        VARCHAR(60),
    expectation    VARCHAR(120),
    column_name    VARCHAR(60),
    success        BOOLEAN,
    unexpected_pct DOUBLE PRECISION,
    rows_checked   BIGINT
);
CREATE TABLE monitoring.ml_metrics (
    run_ts     TIMESTAMP,
    run_id     VARCHAR(64),
    model_name VARCHAR(60),
    metric     VARCHAR(40),
    value      DOUBLE PRECISION,
    promoted   BOOLEAN
);
ALTER TABLE monitoring.realtime_metrics OWNER TO etl_writer;
ALTER TABLE monitoring.realtime_alerts  OWNER TO etl_writer;
ALTER TABLE monitoring.dq_results       OWNER TO etl_writer;
ALTER TABLE monitoring.ml_metrics       OWNER TO etl_writer;
GRANT SELECT ON ALL TABLES IN SCHEMA monitoring TO bi_reader;
