/*

Назначение файла:
Проверка корректности загрузки, очистки и преобразования телекоммуникационных данных, 
а также анализ результатов работы pipeline

СУБД: PostgreSQL 16

Содержание:
Тесты 1-5  - проверка исходных данных Raw
Тесты 6-10  - проверка Silver и Quarantine
Тесты 11-15  - проверка аналитических витрин Gold
Тесты 16-18  - аналитические запросы и анализ покрытия
Тест 19  - проверка повторного запуска
Тесты 20-21  - анализ временного диапазона и свежести KPI

Порядок выполнения:
1) Запустить DAG загрузки Raw
2) Запустить DAG обработки Silver
3) Дождаться успешного завершения Gold
4) Выполнить SQL запросы
5) Для теста 19 сравнить результаты до и после повторного запуска pipeline

Все запросы выполняются в режиме чтения данных
*/

-- Тест 1 Проверка количества записей в слое Raw

SELECT
    'KPI' AS source,
    COUNT(*) AS total_rows
FROM raw.network_kpi

UNION ALL

SELECT
    'Events',
    COUNT(*)
FROM raw.network_events

UNION ALL

SELECT
    'Infrastructure',
    COUNT(*)
FROM raw.network_infrastructure;

-- Тест 2 Проверка режимов загрузки KPI

SELECT
    _source_file,
    _load_mode,
    COUNT(*) AS total_rows
FROM raw.network_kpi
GROUP BY _source_file, _load_mode;

-- Тест 3 Поиск отрицательной задержки

SELECT
    timestamp,
    tower_id,
    latency,
    _source_file,
    _load_mode
FROM raw.network_kpi
WHERE latency < 0;

-- Тест 4 Поиск повторяющихся ключей KPI

SELECT
    timestamp,
    tower_id,
    COUNT(*) AS duplicate_count
FROM raw.network_kpi
GROUP BY timestamp, tower_id
HAVING COUNT(*) > 1
ORDER BY timestamp;

-- Тест 5 Анализ конфликтующих записей KPI

SELECT
    timestamp,
    tower_id,
    users_connected,
    download_speed,
    upload_speed,
    latency,
    weather,
    congestion,
    _load_mode
FROM raw.network_kpi
WHERE tower_id = 5
    AND timestamp = '2025-01-28 23:00:00'
ORDER BY _load_mode;

-- Тест 6 Баланс данных между слоями

SELECT
    'KPI' AS data_type,
    (SELECT COUNT(*) FROM raw.network_kpi)
        AS raw_count,
    (SELECT COUNT(*) FROM silver.network_kpi)
        AS silver_count,
    (SELECT COUNT(*) FROM quarantine.network_kpi)
        AS quarantine_count

UNION ALL

SELECT
    'Events',
    (SELECT COUNT(*) FROM raw.network_events),
    (SELECT COUNT(*) FROM silver.network_events),
    (SELECT COUNT(*) FROM quarantine.network_events);

-- Тест 7 Статистика ошибок качества данных

SELECT
    'KPI' AS data_type,
    quarantine_reason,
    COUNT(*) AS error_count
FROM quarantine.network_kpi
GROUP BY quarantine_reason

UNION ALL

SELECT
    'Events',
    quarantine_reason,
    COUNT(*)
FROM quarantine.network_events
GROUP BY quarantine_reason

ORDER BY data_type, error_count DESC;

-- Тест 8 Проверка обработки отрицательной задержки

SELECT
    timestamp,
    tower_id,
    latency,
    quarantine_reason,
    _source_file
FROM quarantine.network_kpi
WHERE latency < 0;

-- Тест 9 Проверка корректности очищенных KPI

SELECT COUNT(*) AS invalid_records
FROM silver.network_kpi
WHERE latency < 0;

-- Тест 10 Результаты автоматических DQ-проверок

SELECT
    dq_check_name,
    dq_check_result,
    failed_rows_count,
    details
FROM quarantine.dq_checks_results
ORDER BY id;

-- Тест 11 Проверка количества строк в Gold

SELECT
    'tower_hour' AS mart_name,
    COUNT(*) AS total_rows
FROM gold.tower_hour

UNION ALL

SELECT
    'region_technology_day',
    COUNT(*)
FROM gold.region_technology_day;

-- Тест 12 Сверка количества измерений Silver и Gold

SELECT
    (SELECT COUNT(*)
     FROM silver.network_kpi)
        AS silver_kpi,

    (SELECT SUM(measurement_count)
     FROM gold.tower_hour)
        AS gold_hour,

    (SELECT SUM(measurement_count)
     FROM gold.region_technology_day)
        AS gold_day;
    
   -- Тест 13 Сверка количества событий

SELECT
    (SELECT COUNT(*)
     FROM silver.network_events)
        AS silver_events,

    (SELECT SUM(event_count)
     FROM gold.tower_hour)
        AS gold_hour_events,

    (SELECT SUM(event_count)
     FROM gold.region_technology_day)
        AS gold_day_events;
    
   -- Тест 14 Анализ часовой витрины

SELECT *
FROM gold.tower_hour
ORDER BY hour_start, tower_id
LIMIT 20;

-- Тест 15 Анализ дневной витрины

SELECT *
FROM gold.region_technology_day
ORDER BY day, region, technology
LIMIT 20;

-- Тест 16 Анализ перегрузки сети. ТОП-10 групп по доле перегрузки

SELECT
    day,
    region,
    technology,
    tower_count,
    measurement_count,
    congestion_count,

    ROUND(
        100.0 * congestion_count
        / NULLIF(measurement_count, 0),
        2
    ) AS congestion_percent,

    ROUND(avg_latency::numeric, 2)
        AS average_latency,

    event_count

FROM gold.region_technology_day

WHERE measurement_count >= 24

ORDER BY
    congestion_percent DESC,
    average_latency DESC

LIMIT 10;


-- Тест 17 Детализация перегрузки сети для региона Msk за 14 января 2025 года

SELECT
    tower_id,
    city,
    technology,
    hour_start,
    ROUND(avg_users_connected::numeric, 2)
        AS avg_users,
    ROUND(avg_latency::numeric, 2)
        AS avg_latency,
    congestion_count,
    event_count

FROM gold.tower_hour

WHERE region = 'Msk'
    AND technology = '5G'
    AND hour_start::date = '2025-01-14'
    AND congestion_count > 0

ORDER BY hour_start;

-- Тест 18 Анализ покрытия инфраструктуры KPI

SELECT
    (SELECT COUNT(*)
     FROM silver.network_infrastructure)
        AS total_towers,

    (SELECT COUNT(DISTINCT tower_id)
     FROM silver.network_kpi)
        AS towers_with_kpi,

    ROUND(
        100.0 *
        (SELECT COUNT(DISTINCT tower_id)
         FROM silver.network_kpi)
        /
        NULLIF(
            (SELECT COUNT(*)
             FROM silver.network_infrastructure),
            0
        ),
        2
    ) AS coverage_percent;
    
   -- Тест 19 Проверка повторного запуска без дублирования данных
   -- выполняем до и после повторного запуска

SELECT
    'tower_hour' AS table_name,
    COUNT(*) AS total_rows,
    MD5(
        STRING_AGG(
            t::text,
            ','
            ORDER BY tower_id, hour_start
        )
    ) AS checksum
FROM gold.tower_hour t

UNION ALL

SELECT
    'region_technology_day',
    COUNT(*),
    MD5(
        STRING_AGG(
            t::text,
            ','
            ORDER BY day, region, technology
        )
    )
FROM gold.region_technology_day t;

-- Тест 20 Анализ временного диапазона данных по вышкам

SELECT
    tower_id,
    MIN(timestamp) AS first_measurement,
    MAX(timestamp) AS last_measurement,
    COUNT(*) AS measurement_count
FROM silver.network_kpi
GROUP BY tower_id
ORDER BY tower_id;

-- Тест 21 Результат автоматической проверки свежести KPI

SELECT
    dq_check_name,
    dq_check_result,
    failed_rows_count,
    details,
    checked_at
FROM quarantine.dq_checks_results
WHERE dq_check_name = 'dq_kpi_freshness'
ORDER BY checked_at DESC, id DESC
LIMIT 1;