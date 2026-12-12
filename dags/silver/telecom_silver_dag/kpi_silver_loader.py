from logging import Logger
from sqlalchemy import text


class KpiSilverLoader:
    def __init__(self, engine, log: Logger) -> None:
        self.engine = engine
        self.log = log

    def load_kpi(self) -> None:
        with self.engine.begin() as conn:
            conn.execute(text("TRUNCATE TABLE silver.network_kpi, quarantine.network_kpi;"))


            bad_res = conn.execute(
                text(
                    """
                    WITH checked AS (
                        SELECT
                            r.*,
                            CONCAT_WS('; ',
                                CASE WHEN r.timestamp IS NULL OR r.tower_id IS NULL
                                       OR r.users_connected IS NULL OR r.download_speed IS NULL
                                       OR r.upload_speed IS NULL OR r.latency IS NULL
                                       OR r.congestion IS NULL OR NULLIF(TRIM(r.weather), '') IS NULL
                                     THEN 'MISSING_REQUIRED_FIELD' END,
                                CASE WHEN r.latency < 0 OR r.download_speed <= 0
                                       OR r.upload_speed <= 0 OR r.users_connected < 0
                                       OR r.congestion NOT IN (0, 1)
                                     THEN 'INVALID_KPI_RANGE' END,
                                CASE WHEN i.tower_id IS NULL
                                     THEN 'BROKEN_FK_TOWER_ID' END
                            ) AS reason
                        FROM raw.network_kpi r
                        LEFT JOIN silver.network_infrastructure i ON r.tower_id = i.tower_id
                    )
                    INSERT INTO quarantine.network_kpi (
                        timestamp, tower_id, users_connected, download_speed, upload_speed,
                        latency, weather, congestion, _source_file, quarantine_reason
                    )
                    SELECT
                        timestamp, tower_id, users_connected, download_speed, upload_speed,
                        latency, weather, congestion, _source_file, reason
                    FROM checked
                    WHERE reason <> '';
                    """
                )
            )


            dup_res = conn.execute(
                text(
                    """
                    WITH valid_rows AS (
                        SELECT
                            r.*,
                            ROW_NUMBER() OVER (
                                PARTITION BY CAST(r.timestamp AS TIMESTAMP), r.tower_id
                                ORDER BY CASE WHEN r._load_mode = 'batch' THEN 0 ELSE 1 END, r._loaded_at ASC
                            ) AS rn
                        FROM raw.network_kpi r
                        INNER JOIN silver.network_infrastructure i ON r.tower_id = i.tower_id
                        WHERE r.timestamp IS NOT NULL AND r.tower_id IS NOT NULL
                          AND r.users_connected IS NOT NULL AND r.download_speed IS NOT NULL
                          AND r.upload_speed IS NOT NULL AND r.latency IS NOT NULL
                          AND r.congestion IS NOT NULL AND NULLIF(TRIM(r.weather), '') IS NOT NULL
                          AND r.latency >= 0 AND r.download_speed > 0
                          AND r.upload_speed > 0 AND r.users_connected >= 0
                          AND r.congestion IN (0, 1)
                    )
                    INSERT INTO quarantine.network_kpi (
                        timestamp, tower_id, users_connected, download_speed, upload_speed,
                        latency, weather, congestion, _source_file, quarantine_reason
                    )
                    SELECT
                        timestamp, tower_id, users_connected, download_speed, upload_speed,
                        latency, weather, congestion, _source_file, 'DUPLICATE_KEY (timestamp, tower_id)'
                    FROM valid_rows
                    WHERE rn > 1;
                    """
                )
            )


            ok_res = conn.execute(
                text(
                    """
                    WITH valid_rows AS (
                        SELECT
                            CAST(r.timestamp AS TIMESTAMP) AS ts,
                            r.tower_id,
                            CAST(r.users_connected AS INTEGER) AS users_connected,
                            r.download_speed,
                            r.upload_speed,
                            r.latency,
                            TRIM(r.weather) AS weather,
                            CAST(r.congestion AS SMALLINT) AS congestion,
                            ROW_NUMBER() OVER (
                                PARTITION BY CAST(r.timestamp AS TIMESTAMP), r.tower_id
                                ORDER BY CASE WHEN r._load_mode = 'batch' THEN 0 ELSE 1 END, r._loaded_at ASC
                            ) AS rn
                        FROM raw.network_kpi r
                        INNER JOIN silver.network_infrastructure i ON r.tower_id = i.tower_id
                        WHERE r.timestamp IS NOT NULL AND r.tower_id IS NOT NULL
                          AND r.users_connected IS NOT NULL AND r.download_speed IS NOT NULL
                          AND r.upload_speed IS NOT NULL AND r.latency IS NOT NULL
                          AND r.congestion IS NOT NULL AND NULLIF(TRIM(r.weather), '') IS NOT NULL
                          AND r.latency >= 0 AND r.download_speed > 0
                          AND r.upload_speed > 0 AND r.users_connected >= 0
                          AND r.congestion IN (0, 1)
                    )
                    INSERT INTO silver.network_kpi (
                        timestamp, tower_id, users_connected, download_speed, upload_speed,
                        latency, weather, congestion
                    )
                    SELECT ts, tower_id, users_connected, download_speed, upload_speed,
                           latency, weather, congestion
                    FROM valid_rows
                    WHERE rn = 1;
                    """
                )
            )

        self.log.info(
            f"KPI processed: {ok_res.rowcount} -> silver, {bad_res.rowcount + dup_res.rowcount} -> quarantine"
        )