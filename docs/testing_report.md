# Тестирование пайплайна

Проведена проверка развёртывания проекта с нуля на Windows 10, выполнение всех DAG, содержимое таблиц после каждого этапа обработки и результаты повторного запуска.
Все запросы, которые использовались при тестировании, собраны в [validation_checks.sql](../sql/validation_checks.sql)

## Окружение

- Windows 10 22H2, WSL 2
- Docker Desktop, Docker Compose 5.8.1
- PostgreSQL 16
- Apache Airflow 2.9.3
- DBeaver Community

## Запуск DAG

| DAG | Задачи | Время выполнения |
|---|---:|---:|
| telecom_raw_load_dag | 4/4 | 22 сек. |
| telecom_silver_dq_dag | 6/6 | 38 сек. |
| telecom_gold_marts_dag | 2/2 | 10 сек. |

Все задачи завершились со статусом `success`

## Загрузка данных

В Raw загрузились все четыре исходных файла

| Файл | Записей |
|---|---:|
| Telecom_Network_Data_Data_Engineer.csv | 3605 |
| kpi_incremental_batch.csv | 52 |
| network_events.json | 1106 |
| network_infrastructure.csv | 500 |


## Очистка данных

После выполнения Silver было сверено количество записей между Raw, Silver и Quarantine

| Данные | Raw | Silver | Quarantine |
|---|---:|---:|---:|
| KPI | 3657 | 3605 | 52 |
| Events | 1106 | 1100 | 6 |

В обоих случаях количество строк в Raw совпадает с суммой строк в Silver и Quarantine

### Что попало в Quarantine

| Причина | KPI | Events |
|---|---:|---:|
| DUPLICATE_KEY | 49 | 2 |
| MISSING_REQUIRED_FIELD | 1 | 2 |
| BROKEN_FK_TOWER_ID | 1 | 2 |
| INVALID_KPI_RANGE | 1 | 0 |

Всего в карантин попало 58 записей, из них 51 дубликаты.
52 записи из `kpi_incremental_batch.csv` были отклонены.

### Пример обработки ошибочной записи

В дополнительном файле KPI обнаружено измерение с отрицательной
задержкой у вышки №5 за 28 января в 23:00.

```sql
SELECT timestamp, tower_id, latency, _source_file
FROM raw.network_kpi
WHERE latency < 0;
```

| timestamp | tower_id | latency | _source_file |
|---|---:|---:|---|
| 2025-01-28 23:00:00 | 5 | -25 | kpi_incremental_batch.csv |

После обработки запись оказалась в `quarantine.network_kpi` с причиной `INVALID_KPI_RANGE`

В Silver записей с отрицательной задержкой не осталось.

```sql
SELECT COUNT(*)
FROM silver.network_kpi
WHERE latency < 0;

-- Результат: 0
```

## Проверка свежести KPI

К существующим восьми DQ-проверкам добавлена проверка `dq_kpi_freshness` в [dq_checks_loader.py](../dags/silver/telecom_silver_dag/dq_checks_loader.py).

Она выполняется в задаче `dq_checks_run` после очистки данных.
Проверка размещена в Silver, поскольку последние поступившие измерения могут оказаться некорректными и уйти в карантин.

Поскольку используется исторический датасет, свежесть данных определяется относительно самого позднего измерения в таблице `silver.network_kpi`

Для каждой вышки определяется время последнего измерения. Если оно отстаёт от максимального времени по всему набору более чем на 24 часа, фиксируется нарушение

```sql
SELECT tower_id
FROM silver.network_kpi
GROUP BY tower_id
HAVING MAX(timestamp) <
    (SELECT MAX(timestamp) FROM silver.network_kpi)
    - INTERVAL '24 hours';
```

Дополнительно проверили временной диапазон данных по каждой вышке.

```sql
SELECT
    tower_id,
    MIN(timestamp) AS first_measurement,
    MAX(timestamp) AS last_measurement,
    COUNT(*) AS measurement_count
FROM silver.network_kpi
GROUP BY tower_id
ORDER BY tower_id;
```

Для всех пяти вышек получено по 721 измерению за период
с 01.01.2025 00:00 по 31.01.2025 00:00.

Результат автоматической проверки в `quarantine.dq_checks_results`:

| dq_check_name | dq_check_result | failed_rows_count |
|---|---:|---:|
| dq_kpi_freshness | 0 | 0 |

Вышек с отставанием более чем на 24 часа на текущем наборе данных не обнаружено.

Проверка охватывает вышки, для которых в Silver присутствует хотя бы одно измерение.

## Проверка витрин Gold

После выполнения `telecom_gold_marts_dag` сформировались две витрины.

| Витрина | Количество строк |
|---|---:|
| gold.tower_hour | 3605 |
| gold.region_technology_day | 155 |

Для проверки агрегации проведено сравнение количества измерений и событий в Silver с суммами `measurement_count` и `event_count` в обеих витринах.

| Показатель | Silver | tower_hour | region_technology_day |
|---|---:|---:|---:|
| Измерения KPI | 3605 | 3605 | 3605 |
| События | 1100 | 1100 | 1100 |

Расхождений на текущем наборе данных не обнаружено.

## Повторный запуск

Количество записей в таблицах KPI и событий в Raw, Silver и Quarantine после повторного запуска осталось прежним.

Для витрин дополнительно проведено сравнение контрольных сумм MD5.
Перед расчётом строки сортировались по ключам витрин, чтобы порядок выдачи записей не влиял на результат.

| Витрина | Первый запуск | Повторный запуск | MD5 |
|---|---:|---:|---|
| tower_hour | 3605 | 3605 | Совпадает |
| region_technology_day | 155 | 155 | Совпадает |

Количество строк и содержимое обеих витрин после повторного запуска не изменились.

Таблица `quarantine.dq_checks_results` хранит историю проверок, поэтому при каждом запуске в неё добавляются новые записи.

## Анализ данных

Для примера использования витрин проанализировали, в какие дни наблюдалась наибольшая доля измерений с признаком перегрузки.

```sql
SELECT
    day,
    region,
    technology,
    measurement_count,
    congestion_count,
    ROUND(
        100.0 * congestion_count /
        NULLIF(measurement_count, 0), 2
    ) AS congestion_percent,
    event_count
FROM gold.region_technology_day
WHERE measurement_count >= 24
ORDER BY congestion_percent DESC, avg_latency DESC
LIMIT 5;
```

| Дата | Регион | Технология | Перегрузка, % | События |
|---|---|---|---:|---:|
| 14.01.2025 | Msk | 5G | 25,00 | 8 |
| 30.01.2025 | Tat | 4G | 16,67 | 7 |
| 30.01.2025 | Spl | 5G | 16,67 | 10 |
| 09.01.2025 | Spl | 5G | 16,67 | 7 |
| 16.01.2025 | Tat | 4G | 12,50 | 9 |

Самая высокая доля перегруженных измерений зафиксирована 14 января в Msk (5G)- 6 из 24 измерений.
При детализации через `gold.tower_hour` можно посмотреть конкретную вышку и часы возникновения перегрузки.
