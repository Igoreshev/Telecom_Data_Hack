from logging import Logger
from sqlalchemy import text


class GoldLoader:
    def __init__(self, engine, log: Logger) -> None:
        self.engine = engine
        self.log = log

    def refresh(self) -> None:
        # Обе витрины обновляются в одной транзакции: при ошибке старые данные сохранятся.
        with self.engine.begin() as conn:
            count = conn.execute(text('SELECT count(*) FROM silver.network_kpi')).scalar()
            if not count:
                raise ValueError('Silver KPI пуст: сначала запустите raw и silver')
            conn.execute(text('TRUNCATE TABLE gold.tower_hour, gold.region_technology_day'))
            result_hour = conn.execute(text('''
                WITH kpi AS (
                    SELECT tower_id, date_trunc('hour', "timestamp") AS hour_start,
                           count(*) AS measurement_count,
                           avg(users_connected) AS avg_users_connected,
                           avg(download_speed) AS avg_download_speed,
                           avg(upload_speed) AS avg_upload_speed,
                           avg(latency) AS avg_latency, max(latency) AS max_latency,
                           sum(congestion)::bigint AS congestion_count
                    FROM silver.network_kpi GROUP BY tower_id, date_trunc('hour', "timestamp")
                ), event_counts AS (
                    SELECT tower_id, date_trunc('hour', event_timestamp) AS hour_start,
                           count(*) AS event_count
                    FROM silver.network_events GROUP BY tower_id, date_trunc('hour', event_timestamp)
                )
                INSERT INTO gold.tower_hour
                SELECT k.tower_id, k.hour_start, i.region, i.city, i.technology,
                       k.measurement_count, k.avg_users_connected, k.avg_download_speed,
                       k.avg_upload_speed, k.avg_latency, k.max_latency, k.congestion_count,
                       coalesce(e.event_count, 0)
                FROM kpi k JOIN silver.network_infrastructure i USING (tower_id)
                LEFT JOIN event_counts e ON e.tower_id = k.tower_id AND e.hour_start = k.hour_start
            '''))
            result_day = conn.execute(text('''
                INSERT INTO gold.region_technology_day
                SELECT hour_start::date, region, technology, count(DISTINCT tower_id),
                       sum(measurement_count)::bigint,
                       sum(avg_users_connected * measurement_count) / sum(measurement_count),
                       sum(avg_download_speed * measurement_count) / sum(measurement_count),
                       sum(avg_upload_speed * measurement_count) / sum(measurement_count),
                       sum(avg_latency * measurement_count) / sum(measurement_count),
                       max(max_latency), sum(congestion_count)::bigint, sum(event_count)::bigint
                FROM gold.tower_hour GROUP BY hour_start::date, region, technology
            '''))
        self.log.info('Gold refreshed: tower_hour=%s, region_technology_day=%s', result_hour.rowcount, result_day.rowcount)
