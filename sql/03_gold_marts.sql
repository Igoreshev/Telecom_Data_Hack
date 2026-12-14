CREATE SCHEMA IF NOT EXISTS gold;

-- Одна строка на вышку и час; события предварительно агрегированы отдельно.
CREATE TABLE IF NOT EXISTS gold.tower_hour (
    tower_id INTEGER NOT NULL,
    hour_start TIMESTAMP NOT NULL,
    region TEXT NOT NULL,
    city TEXT NOT NULL,
    technology TEXT NOT NULL,
    measurement_count BIGINT NOT NULL,
    avg_users_connected DOUBLE PRECISION,
    avg_download_speed DOUBLE PRECISION,
    avg_upload_speed DOUBLE PRECISION,
    avg_latency DOUBLE PRECISION,
    max_latency DOUBLE PRECISION,
    congestion_count BIGINT NOT NULL,
    event_count BIGINT NOT NULL,
    PRIMARY KEY (tower_id, hour_start)
);

-- Одна строка на регион, технологию и день. Средние взвешены по измерениям.
CREATE TABLE IF NOT EXISTS gold.region_technology_day (
    day DATE NOT NULL,
    region TEXT NOT NULL,
    technology TEXT NOT NULL,
    tower_count BIGINT NOT NULL,
    measurement_count BIGINT NOT NULL,
    avg_users_connected DOUBLE PRECISION,
    avg_download_speed DOUBLE PRECISION,
    avg_upload_speed DOUBLE PRECISION,
    avg_latency DOUBLE PRECISION,
    max_latency DOUBLE PRECISION,
    congestion_count BIGINT NOT NULL,
    event_count BIGINT NOT NULL,
    PRIMARY KEY (day, region, technology)
);
