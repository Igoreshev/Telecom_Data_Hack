from logging import Logger
from sqlalchemy import text


class EventsSilverLoader:
    def __init__(self, engine, log: Logger) -> None:
        self.engine = engine
        self.log = log

    def load_events(self) -> None:
        with self.engine.begin() as conn:
            conn.execute(text("TRUNCATE TABLE silver.network_events, quarantine.network_events;"))

            bad_res = conn.execute(
                text(
                    """
                    WITH checked AS (
                        SELECT
                            r.*,
                            CONCAT_WS('; ',
                                CASE WHEN NULLIF(TRIM(r.event_id), '') IS NULL
                                       OR r.tower_id IS NULL
                                       OR NULLIF(TRIM(r.event_timestamp), '') IS NULL
                                       OR NULLIF(TRIM(r.event_type), '') IS NULL
                                       OR NULLIF(TRIM(r.severity), '') IS NULL
                                       OR NULLIF(TRIM(r.resolution_status), '') IS NULL
                                     THEN 'MISSING_REQUIRED_FIELD' END,
                                CASE WHEN i.tower_id IS NULL
                                     THEN 'BROKEN_FK_TOWER_ID' END
                            ) AS reason
                        FROM raw.network_events r
                        LEFT JOIN silver.network_infrastructure i ON r.tower_id = i.tower_id
                    )
                    INSERT INTO quarantine.network_events (
                        event_id, tower_id, event_timestamp, event_type, severity,
                        description, resolution_status, _source_file, quarantine_reason
                    )
                    SELECT
                        event_id, tower_id, event_timestamp, event_type, severity,
                        description, resolution_status, _source_file, reason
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
                            ROW_NUMBER() OVER (PARTITION BY TRIM(r.event_id) ORDER BY r._loaded_at ASC) AS rn
                        FROM raw.network_events r
                        INNER JOIN silver.network_infrastructure i ON r.tower_id = i.tower_id
                        WHERE NULLIF(TRIM(r.event_id), '') IS NOT NULL
                          AND r.tower_id IS NOT NULL
                          AND NULLIF(TRIM(r.event_timestamp), '') IS NOT NULL
                          AND NULLIF(TRIM(r.event_type), '') IS NOT NULL
                          AND NULLIF(TRIM(r.severity), '') IS NOT NULL
                          AND NULLIF(TRIM(r.resolution_status), '') IS NOT NULL
                    )
                    INSERT INTO quarantine.network_events (
                        event_id, tower_id, event_timestamp, event_type, severity,
                        description, resolution_status, _source_file, quarantine_reason
                    )
                    SELECT
                        event_id, tower_id, event_timestamp, event_type, severity,
                        description, resolution_status, _source_file, 'DUPLICATE_KEY (event_id)'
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
                            TRIM(r.event_id) AS event_id,
                            r.tower_id,
                            CAST(r.event_timestamp AS TIMESTAMP) AS event_timestamp,
                            TRIM(r.event_type) AS event_type,
                            TRIM(r.severity) AS severity,
                            r.description,
                            TRIM(r.resolution_status) AS resolution_status,
                            ROW_NUMBER() OVER (PARTITION BY TRIM(r.event_id) ORDER BY r._loaded_at ASC) AS rn
                        FROM raw.network_events r
                        INNER JOIN silver.network_infrastructure i ON r.tower_id = i.tower_id
                        WHERE NULLIF(TRIM(r.event_id), '') IS NOT NULL
                          AND r.tower_id IS NOT NULL
                          AND NULLIF(TRIM(r.event_timestamp), '') IS NOT NULL
                          AND NULLIF(TRIM(r.event_type), '') IS NOT NULL
                          AND NULLIF(TRIM(r.severity), '') IS NOT NULL
                          AND NULLIF(TRIM(r.resolution_status), '') IS NOT NULL
                    )
                    INSERT INTO silver.network_events (
                        event_id, tower_id, event_timestamp, event_type, severity, description, resolution_status
                    )
                    SELECT event_id, tower_id, event_timestamp, event_type, severity, description, resolution_status
                    FROM valid_rows
                    WHERE rn = 1;
                    """
                )
            )

        self.log.info(
            f"Events processed: {ok_res.rowcount} -> silver, {bad_res.rowcount + dup_res.rowcount} -> quarantine"
        )