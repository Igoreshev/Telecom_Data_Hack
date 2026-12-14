from logging import Logger
from sqlalchemy import text


class DqChecksLoader:
    CHECKS = [
        (
            "raw.network_infrastructure",
            "dq_infra_min_rows_500",
            "SELECT CASE WHEN COUNT(*) >= 500 THEN 0 ELSE 1 END FROM silver.network_infrastructure",
            "Полнота справочника (>= 500 базовых станций)",
        ),
        (
            "raw.network_kpi",
            "dq_kpi_completeness_nulls",
            "SELECT COUNT(*) FROM quarantine.network_kpi WHERE quarantine_reason LIKE '%MISSING_REQUIRED_FIELD%'",
            "Пропуски обязательных полей KPI",
        ),
        (
            "raw.network_kpi",
            "dq_kpi_valid_ranges",
            "SELECT COUNT(*) FROM quarantine.network_kpi WHERE quarantine_reason LIKE '%INVALID_KPI_RANGE%'",
            "Допустимые диапазоны KPI (latency >= 0, speed > 0)",
        ),
        (
            "raw.network_kpi",
            "dq_kpi_referential_integrity",
            "SELECT COUNT(*) FROM quarantine.network_kpi WHERE quarantine_reason LIKE '%BROKEN_FK_TOWER_ID%'",
            "Ссылочная целостность tower_id со справочником",
        ),
        (
            "raw.network_kpi",
            "dq_kpi_uniqueness",
            "SELECT COUNT(*) FROM quarantine.network_kpi WHERE quarantine_reason LIKE '%DUPLICATE_KEY%'",
            "Уникальность по ключу (timestamp, tower_id)",
        ),
        (
            "raw.network_events",
            "dq_events_completeness_nulls",
            "SELECT COUNT(*) FROM quarantine.network_events WHERE quarantine_reason LIKE '%MISSING_REQUIRED_FIELD%'",
            "Пропуски обязательных полей событий",
        ),
        (
            "raw.network_events",
            "dq_events_referential_integrity",
            "SELECT COUNT(*) FROM quarantine.network_events WHERE quarantine_reason LIKE '%BROKEN_FK_TOWER_ID%'",
            "Ссылочная целостность tower_id в событиях",
        ),
        (
            "raw.network_events",
            "dq_events_uniqueness",
            "SELECT COUNT(*) FROM quarantine.network_events WHERE quarantine_reason LIKE '%DUPLICATE_KEY%'",
            "Уникальность event_id",
        ),
        (
            "silver.network_kpi",
            "dq_kpi_freshness",
            """
            SELECT COUNT(*) FROM (
                SELECT tower_id
                FROM silver.network_kpi
                GROUP BY tower_id
                HAVING MAX(timestamp) < (SELECT MAX(timestamp) FROM silver.network_kpi) - INTERVAL '24 hours'
            ) t
            """,
            "Свежесть KPI: отсутствие станций с отставанием данных более 24 часов",
        ),
        (
            "silver.network_kpi",
            "dq_kpi_freshness",
            """
            WITH expected AS (
                SELECT generate_series(1, 5) AS tower_id
                UNION
                SELECT tower_id FROM silver.network_kpi
            ), latest AS (
                SELECT tower_id, MAX(timestamp) AS last_measurement
                FROM silver.network_kpi
                GROUP BY tower_id
            )
            SELECT COUNT(*)
            FROM expected
            LEFT JOIN latest USING (tower_id)
            WHERE last_measurement IS NULL
               OR last_measurement < TIMESTAMP '2025-01-31 00:00:00'
            """,
            "Число вышек без KPI с 31.01.2025 00:00",
        )
    ]

    def __init__(self, engine, log: Logger) -> None:
        self.engine = engine
        self.log = log

    def run_checks(self) -> None:
        with self.engine.begin() as conn:
            for table_name, check_name, sql_query, details in self.CHECKS:
                failed_count = conn.execute(text(sql_query)).scalar() or 0
                dq_result = 0 if failed_count == 0 else 1
                conn.execute(
                    text(
                        """
                        INSERT INTO quarantine.dq_checks_results (
                            table_name, dq_check_name, dq_check_result, failed_rows_count, details
                        )
                        VALUES (:tbl, :chk, :res, :cnt, :det)
                        """
                    ),
                    {
                        "tbl": table_name,
                        "chk": check_name,
                        "res": dq_result,
                        "cnt": failed_count,
                        "det": details,
                    },
                )
                self.log.info(f"[DQ] {check_name}: result={dq_result}, failed_rows={failed_count}")