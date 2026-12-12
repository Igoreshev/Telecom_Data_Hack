-- Справочник базовых станций AS IS, без ограничений
CREATE TABLE IF NOT EXISTS raw.network_infrastructure (
    tower_id          INTEGER,
    region            TEXT,
    city              TEXT,
    technology        TEXT,
    installation_date TEXT,
    equipment_type    TEXT,
    vendor            TEXT,
    _source_file      TEXT,
    _load_mode        TEXT,
    _loaded_at        TIMESTAMPTZ
);

-- Метрики сети KPI AS IS, допускаем NULL и битые значения для передачи в DQ
CREATE TABLE IF NOT EXISTS raw.network_kpi (
    timestamp         TEXT,
    tower_id          INTEGER,
    users_connected   DOUBLE PRECISION,
    download_speed    DOUBLE PRECISION,
    upload_speed      DOUBLE PRECISION,
    latency           DOUBLE PRECISION,
    weather           TEXT,
    congestion        INTEGER,
    _source_file      TEXT,
    _load_mode        TEXT,
    _loaded_at        TIMESTAMPTZ
);

-- События сети из JSON
CREATE TABLE IF NOT EXISTS raw.network_events (
    event_id          TEXT,
    tower_id          INTEGER,
    event_timestamp   TEXT,
    event_type        TEXT,
    severity          TEXT,
    description       TEXT,
    resolution_status TEXT,
    _source_file      TEXT,
    _load_mode        TEXT,
    _loaded_at        TIMESTAMPTZ
);

-- Служебная таблица состояния загрузок и курсоров паттерн srv_wf_settings
CREATE TABLE IF NOT EXISTS raw.srv_wf_settings (
    id                SERIAL PRIMARY KEY,
    workflow_key      TEXT UNIQUE NOT NULL,
    workflow_settings JSONB NOT NULL,
    updated_at        TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP
);