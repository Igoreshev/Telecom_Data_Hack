CREATE TABLE IF NOT EXISTS silver.network_infrastructure (
    tower_id          INTEGER PRIMARY KEY,
    region            TEXT NOT NULL,
    city              TEXT NOT NULL,
    technology        TEXT NOT NULL,
    installation_date DATE NOT NULL,
    equipment_type    TEXT NOT NULL,
    vendor            TEXT NOT NULL,
    _loaded_at        TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS silver.network_kpi (
    timestamp         TIMESTAMP NOT NULL,
    tower_id          INTEGER NOT NULL REFERENCES silver.network_infrastructure(tower_id),
    users_connected   INTEGER NOT NULL CHECK (users_connected >= 0),
    download_speed    DOUBLE PRECISION NOT NULL CHECK (download_speed > 0),
    upload_speed      DOUBLE PRECISION NOT NULL CHECK (upload_speed > 0),
    latency           DOUBLE PRECISION NOT NULL CHECK (latency >= 0),
    weather           TEXT NOT NULL,
    congestion        SMALLINT NOT NULL CHECK (congestion IN (0, 1)),
    _loaded_at        TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (timestamp, tower_id)
);

CREATE TABLE IF NOT EXISTS silver.network_events (
    event_id          TEXT PRIMARY KEY,
    tower_id          INTEGER NOT NULL REFERENCES silver.network_infrastructure(tower_id),
    event_timestamp   TIMESTAMP NOT NULL,
    event_type        TEXT NOT NULL,
    severity          TEXT NOT NULL,
    description       TEXT,
    resolution_status TEXT NOT NULL,
    _loaded_at        TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP
);


CREATE TABLE IF NOT EXISTS quarantine.network_kpi (
    timestamp         TEXT,
    tower_id          INTEGER,
    users_connected   DOUBLE PRECISION,
    download_speed    DOUBLE PRECISION,
    upload_speed      DOUBLE PRECISION,
    latency           DOUBLE PRECISION,
    weather           TEXT,
    congestion        INTEGER,
    _source_file      TEXT,
    quarantine_reason TEXT NOT NULL,
    quarantined_at    TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS quarantine.network_events (
    event_id          TEXT,
    tower_id          INTEGER,
    event_timestamp   TEXT,
    event_type        TEXT,
    severity          TEXT,
    description       TEXT,
    resolution_status TEXT,
    _source_file      TEXT,
    quarantine_reason TEXT NOT NULL,
    quarantined_at    TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP
);

-- 0 — пройдено, 1 — обнаружены ошибки
CREATE TABLE IF NOT EXISTS quarantine.dq_checks_results (
    id                SERIAL PRIMARY KEY,
    table_name        VARCHAR(255) NOT NULL,
    dq_check_name     VARCHAR(255) NOT NULL,
    checked_at        TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
    dq_check_result   NUMERIC(8, 2) NOT NULL,
    failed_rows_count INTEGER NOT NULL,
    details           TEXT
);