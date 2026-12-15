# Data Engineer — Telecom Data


> **Telecom Data & AI Хакатон совместно с МТС (МИФИ, 2026)**  
> **Направление:** Data Engineer — кейс **Telecom Data Platform**

Воспроизводимый сквозной ETL/ELT-пайплайн для загрузки, очистки, автоматического контроля качества (Data Quality) и витринизации телекоммуникационных данных. Решение обеспечивает аналитиков и ML-команды согласованными, проверенными данными о работе базовых станций, перегрузках и сетевых инцидентах.


## Содержание

1. [Бизнес-задача и цели решения](#1-бизнес-задача-и-цели-решения)
2. [Назначение слоев](#2-назначение-слоев)
3. [Источники данных и модель хранения](#3-источники-данных-и-модель-хранения)
4. [Оркестрация в Apache Airflow и идемпотентность](#4-оркестрация-в-apache-airflow-и-идемпотентность)
5. [Система контроля качества данных (Data Quality & Quarantine)](#5-система-контроля-качества-данных-data-quality--quarantine)
6. [Инструкция по воспроизведению (Быстрый старт)](#6-инструкция-по-воспроизведению-быстрый-старт)
7. [Демонстрация и верификация результатов](#7-демонстрация-и-верификация-результатов)
8. [Runbook: эксплуатация и разбор инцидентов](#8-runbook-эксплуатация-и-разбор-инцидентов)
9. [Структура репозитория](#9-структура-репозитория)
10. [Команда 21](#10-команда-21)

---

## 1. Бизнес-задача и цели решения

Телеком-оператор ежедневно собирает разнородные данные о состоянии мобильной сети: почасовые KPI базовых станций, журналы сетевых инцидентов и справочники инфраструктуры. Сырые выгрузки подвержены пропускам, дублям, аномальным значениям (например, отрицательной задержке) и нарушениям ссылочной целостности.

**Цель проекта** — построить надёжный и полностью воспроизводимый контур обработки данных, который:
- принимает данные из **трёх разнородных источников** в режимах **batch** и **incremental**;
- изолирует сырые данные от аналитических слоёв;
- автоматически выявляет брак по 9 правилам качества данных и отправляет аномальные записи в `quarantine` без остановки пайплайна;
- формирует **две готовые аналитические витрины** в слое `gold` для BI-отчётности и ML-моделей;
- гарантирует **идемпотентность**.

---

## 2. Назначение слоев

| Слой | Назначение | 
| :--- | :--- | 
| **`raw`** | Сырой слой (`AS IS`) | 
| **`silver`** | Очищенный детальный слой | 
| **`quarantine`** | Область карантина и аудит DQ | 
| **`gold`** | Слой аналитических витрин | 
---

---

## 3. Источники данных и модель хранения

### Входные файлы

| Файл | Формат | Режим | Объём | Описание |
| :--- | :--- | :--- | :--- | :--- |
| `network_infrastructure.csv` | CSV | `batch` | 500 строк | Справочник базовых станций (`tower_id` 1..500): регион, город, технология (4G/5G), дата установки, тип оборудования, вендор. Сгенерирован с фиксированным `SEED = 42`. |
| `Telecom_Network_Data_Data_Engineer.csv` | CSV | `batch` | 3 605 строк | Основные почасовые KPI сети по 5 активным вышкам (`tower_id` 1..5) за период `2025-01-01 00:00:00` — `2025-01-31 00:00:00` 721 замер на вышку. |
| `kpi_incremental_batch.csv` | CSV | `incremental` | 52 строки | Инкрементальный батч KPI с намеренно внесёнными аномалиями для проверки DQ: отрицательный `latency = -25`, пропуск `download_speed = NaN`, несуществующий `tower_id = 9999` и 49 дубликатов по ключу `(timestamp, tower_id)`. |
| `network_events.json` | JSON | `incremental` | 1 106 записей | Журнал событий и инцидентов сети (`CONGESTION_ALERT`, `HIGH_LATENCY`, `WEATHER_DEGRADATION`): 1 100 валидных записей + 6 тестовых аномалий (2 битых `tower_id`, 2 дубля `event_id`, 2 пропуска обязательных полей). |

### Описание таблиц слоёв `raw`, `silver` и `quarantine`

- **`raw.srv_wf_settings`** — таблица метаданных загрузок (`workflow_key`, `workflow_settings JSONB`, `updated_at`). Обновляется в одной транзакции с загрузкой данных.
- **`silver.network_infrastructure`** — родительский справочник базовых станций (`PRIMARY KEY (tower_id)`). Грузится строго первым, обновляется по стратегии **SCD1** (`ON CONFLICT (tower_id) DO UPDATE`), чтобы не нарушать внешние ключи дочерних таблиц.
- **`silver.network_kpi`** — очищенные замеры KPI:
  - `PRIMARY KEY (timestamp, tower_id)`
  - `FOREIGN KEY (tower_id) REFERENCES silver.network_infrastructure(tower_id)`
  - `CHECK`: `users_connected >= 0`, `download_speed > 0`, `upload_speed > 0`, `latency >= 0`, `congestion IN (0, 1)`.
- **`silver.network_events`** — очищенные события сети (`PRIMARY KEY (event_id)`, `FOREIGN KEY (tower_id)`).
- **`quarantine.network_kpi` / `quarantine.network_events`** — хранят исходные поля отбракованных строк + `quarantine_reason` (список всех нарушенных правил через `; `) и `quarantined_at`.

### Аналитические витрины слоя `gold`

Обе витрины готовы к прямому подключению BI-инструментов (Superset, Metabase, Grafana) и выгрузке фичей для ML-моделей прогнозирования деградации сети:

1. **`gold.tower_hour`** *(3 605 строк)* — почасовая витрина по базовым станциям.
   - **Ключ:** `(tower_id, hour_start)`.
   - **Состав полей:** `tower_id`, `hour_start`, `region`, `city`, `technology`, `measurement_count`, `avg_users_connected`, `avg_download_speed`, `avg_upload_speed`, `avg_latency`, `max_latency`, `congestion_count`, `event_count`.
   - **Назначение:** детальный мониторинг состояния каждой вышки, поиск локальных всплесков задержки и перегрузок, формирование временных рядов для ML.

2. **`gold.region_technology_day`** *(155 строк)* — дневная сводная витрина по регионам и технологиям (4G / 5G).
   - **Ключ:** `(day, region, technology)`.
   - **Состав полей:** `day`, `region`, `technology`, `tower_count`, `measurement_count`, `avg_users_connected`, `avg_download_speed`, `avg_upload_speed`, `avg_latency`, `max_latency`, `congestion_count`, `event_count`.
   - **Расчет:** средние показатели (`avg_download_speed`, `avg_upload_speed`, `avg_latency`, `avg_users_connected`) рассчитываются как **взвешенные средние** по `measurement_count` (`SUM(avg_metric * measurement_count) / SUM(measurement_count)`).

---

## 4. Оркестрация в Apache Airflow и идемпотентность

### Структура DAG

Основной точкой входа является единый сквозной DAG **`telecom_full_pipeline_dag`** (`dags/telecom_full_pipeline_dag.py`), объединяющий 3 логические группы задач (`TaskGroup`):

```text
[raw_layer]                                                
init_raw_ddl ─> infra_load ─> kpi_load ─> events_load                 
                                           
[silver_dq_layer]
init_silver_ddl ─> infra_silver_load ─> kpi_silver_load ─> events_silver_load ─> dq_checks_run

[gold_marts_layer]
init_gold_ddl ─> refresh_gold
```

- Для изолированной разработки и отладки отдельных слоёв в репозитории также доступны модульные DAG: `telecom_raw_load_dag`, `telecom_silver_dq_dag`, `telecom_gold_marts_dag`. Вся бизнес-логика вынесена в отдельные классы-лоадеры (`InfraLoader`, `KpiLoader`, `EventsLoader`, `InfraSilverLoader`, `KpiSilverLoader`, `EventsSilverLoader`, `DqChecksLoader`, `GoldLoader`).

### Обеспечение идемпотентности и транзакционности

Повторный запуск любого этапа или всего пайплайна не приводит к дублированию данных:
- **Слой `raw`:** для `batch`-источников выполняется `TRUNCATE TABLE` + `INSERT`, для `incremental`-файлов — `DELETE FROM ... WHERE _source_file = :src` + `INSERT`. Данные и метаданные в `raw.srv_wf_settings` фиксируются в **одной транзакции**.
- **Слой `silver` и `quarantine`:** справочник обновляется через `INSERT ... ON CONFLICT (tower_id) DO UPDATE` (SCD1); таблицы фактов и карантина пересобираются атомарно (`TRUNCATE` + вставка чистых/бракованных строк в одной транзакции). При конфликте ключей между `batch` и `incremental` приоритет отдаётся базовой батчевой записи (`ORDER BY CASE WHEN _load_mode = 'batch' THEN 0 ELSE 1 END`), а повторная запись уходит в карантин с пометкой `DUPLICATE_KEY`.
- **Слой `gold`:** перед обновлением проверяется, что `silver.network_kpi` не пуст, затем обе витрины пересобираются в **единой транзакции** — при ошибке старые данные сохраняются.

---

## 5. Система контроля качества данных (Data Quality & Quarantine)

После наполнения `silver` и `quarantine` задача `dq_checks_run` (`DqChecksLoader`) выполняет **9 автоматических проверок** и записывает результаты в журнал `quarantine.dq_checks_results` (`dq_check_result = 0.00` — проверка пройдена, `1.00` — выявлены нарушения, аномалии изолированы в карантин):

| # | Таблица | Имя проверки (`dq_check_name`) | Тип проверки | Результат | Бракованных строк |
| :-: | :--- | :--- | :--- | :-: | :-: |
| 1 | `raw.network_infrastructure` | `dq_infra_min_rows_500` | Полнота справочника (`>= 500` станций) | `0.00` (OK) | `0` |
| 2 | `raw.network_kpi` | `dq_kpi_completeness_nulls` | Полнота (пропуски обязательных полей) | `1.00` (ISSUES) | `1` |
| 3 | `raw.network_kpi` | `dq_kpi_valid_ranges` | Допустимые диапазоны (`latency >= 0`, `speed > 0`) | `1.00` (ISSUES) | `1` |
| 4 | `raw.network_kpi` | `dq_kpi_referential_integrity` | Ссылочная целостность `tower_id` | `1.00` (ISSUES) | `1` |
| 5 | `raw.network_kpi` | `dq_kpi_uniqueness` | Уникальность ключа `(timestamp, tower_id)` | `1.00` (ISSUES) | `49` |
| 6 | `raw.network_events` | `dq_events_completeness_nulls` | Полнота обязательных полей событий | `1.00` (ISSUES) | `2` |
| 7 | `raw.network_events` | `dq_events_referential_integrity` | Ссылочная целостность `tower_id` в событиях | `1.00` (ISSUES) | `2` |
| 8 | `raw.network_events` | `dq_events_uniqueness` | Уникальность `event_id` | `1.00` (ISSUES) | `2` |
| 9 | `silver.network_kpi` | `dq_kpi_freshness` | Свежесть (нет станций с отставанием `> 24 ч`) | `0.00` (OK) | `0` |

### Пример пути ошибочной записи
1. **Источник (`kpi_incremental_batch.csv`):** поступает запись `timestamp = '2025-01-28 23:00:00'`, `tower_id = 5`, `latency = -25`.
2. **Слой `raw` (`raw.network_kpi`):** запись принимается `AS IS` с пометкой `_load_mode = 'incremental'`, не роняя загрузку. В таблице одновременно присутствуют две записи за этот час: валидная батчевая (`latency = 65.21`) и битая инкрементальная (`latency = -25`).
3. **Валидация (`KpiSilverLoader`):** битая строка не проходит проверку `r.latency >= 0` и направляется в `quarantine.network_kpi` с причиной `quarantine_reason = 'INVALID_KPI_RANGE'`.
4. **Слой `silver` (`silver.network_kpi`):** в чистый слой попадает только валидная строка (`latency = 65.21`). Проверка `SELECT COUNT(*) FROM silver.network_kpi WHERE latency < 0` возвращает `0`.
5. **Аудит (`quarantine.dq_checks_results`):** фиксируется `dq_kpi_valid_ranges`: `dq_check_result = 1.00`, `failed_rows_count = 1`.

---

## 6. Инструкция по воспроизведению 

### Предварительные требования

### Клонирование репозитория и настройка `.env`
```bash
git clone <URL_РЕПОЗИТОРИЯ>
cd Telecom_Data_Hack
```

Создайте файл `.env` в корне проекта:
```env
POSTGRES_USER=telecom_user
POSTGRES_PASSWORD=telecom_pass
POSTGRES_DB=telecom_dwh
POSTGRES_PORT=5432
```

### Запуск инфраструктуры в Docker
```bash
docker compose up -d --build
```


- **Airflow Web UI:** [http://localhost:8080](http://localhost:8080) (логин: `admin`, пароль: `admin`)
- **PostgreSQL:** `localhost:5432` | БД: `telecom_dwh` | пользователь: `telecom_user` | пароль: `telecom_pass`

### Остановка окружения
```bash
docker compose down        # остановить контейнеры с сохранением данных БД
docker compose down -v     # полная очистка контейнеров и томов PostgreSQL
```

---

## 7. Демонстрация и верификация результатов

Скрипт `sql/validation_checks.sql` содержит **21 read-only SQL-тест**, полностью проверяющий все слои хранилища:

### Баланс данных без потерь (Тесты 6, 11–13)
| Сущность | `raw` | `silver` | `quarantine` | `gold.tower_hour` | `gold.region_technology_day` |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **Network Infrastructure** | 500 | 500 | — | — | — |
| **Network KPI (измерения)** | 3 657 | 3 605 | 52 | 3 605 *(сумма `measurement_count`)* | 3 605 *(сумма `measurement_count`)* |
| **Network Events (события)** | 1 106 | 1 100 | 6 | 1 100 *(сумма `event_count`)* | 1 100 *(сумма `event_count`)* |
| **Строк в витринах** | — | — | — | **3 605** | **155** |

### Подтверждение идемпотентности (Тест 19)
После повторного запуска `telecom_full_pipeline_dag` количество строк и контрольные суммы `MD5` обеих витрин остаются идентичными:
- `gold.tower_hour`: `3 605` строк | MD5: `7ed170a2fbbeec2c324c46eb47776e6a`
- `gold.region_technology_day`: `155` строк | MD5: `9d6a514a4439420644613da70ba3fca8`

### Пример аналитического запроса и бизнес-выводы (Тесты 16–17)
Запрос к витрине `gold.region_technology_day` выявляет дни и регионы с максимальной долей перегрузки сети:

```sql
SELECT
    day, region, technology, tower_count, measurement_count, congestion_count,
    ROUND(100.0 * congestion_count / NULLIF(measurement_count, 0), 2) AS congestion_percent,
    ROUND(avg_latency::numeric, 2) AS average_latency,
    event_count
FROM gold.region_technology_day
WHERE measurement_count >= 24
ORDER BY congestion_percent DESC, average_latency DESC
LIMIT 5;
```

**Ключевой инсайт:**
- **Пик деградации:** `2025-01-14`, регион **`Msk`**, технология **`5G`** (г. Зеленоград, `tower_id = 5`) — зафиксировано **6 перегруженных часов (25.00% суток)** при средней задержке `105.16 мс` и **8 сетевых инцидентах**.
- Детализация по `gold.tower_hour` (Тест 17) показывает точные проблемные часы (`01:00`, `02:00`, `04:00`, `07:00`, `11:00`, `18:00`), в каждый из которых нагрузка достигала `841–985` подключённых пользователей, задержка подскакивала до `193.99 мс`, и срабатывал инцидент (`event_count = 1`).

---


## 8. Runbook: эксплуатация и разбор инцидентов

Краткая инструкция для дежурного инженера / техподдержки при сопровождении пайплайна:

1. **Падение задачи в `raw_layer` (например, `FileNotFoundError`):**
   - Проверить наличие всех 4 файлов в каталоге `data/` (внутри контейнера: `/opt/airflow/data/`).
   - Открыть логи упавшей задачи в Airflow UI (`Graph` → клик по задаче → `Logs`).
   - После восстановления файла нажать **Clear** на упавшей задаче — благодаря идемпотентности перезапуск безопасен.

2. **Падение задачи `refresh_gold` с ошибкой `Silver KPI пуст`:**
   - Сработала защитная проверка `GoldLoader`: витрины `gold` не были затёрты.
   - Проверить статус группы `silver_dq_layer` и наличие строк в `silver.network_kpi`.

3. **Рост числа записей в `quarantine` или `dq_check_result = 1.00` в `quarantine.dq_checks_results`:**
   - Выполнить диагностику причин брака:
     ```sql
     SELECT quarantine_reason, COUNT(*) FROM quarantine.network_kpi GROUP BY 1;
     SELECT * FROM quarantine.dq_checks_results ORDER BY checked_at DESC LIMIT 9;
     ```
   - При массовом появлении `BROKEN_FK_TOWER_ID` — проверить актуальность справочника `network_infrastructure.csv` (возможно, введены новые вышки без обновления справочника).
   - При срабатывании `dq_kpi_freshness = 1.00` — проверить расписание выгрузки телеметрии по отстающим `tower_id` (Тест 20 в `sql/validation_checks.sql`).

---

## 9. Структура репозитория

```text

|-- Dockerfile.airflow                          # Образ Apache Airflow 2.9.3 + pandas 2.1.4
|-- README.md                                   # Документация проекта
|-- dags
|   |-- gold
|   |   |-- telecom_gold_dag
|   |       |-- gold_loader.py                  # Транзакционная сборка витрин tower_hour и region_technology_day
|   |       `-- telecom_gold_dag.py             # Модульный DAG слоя gold
|   |-- raw
|   |   |-- raw_settings_repository.py          # Подключение к PostgreSQL (BaseHook) + raw.srv_wf_settings
|   |   `-- telecom_raw_dag 
|   |       |-- events_loader.py                # Загрузчик network_events.json (incremental)
|   |       |-- infra_loader.py                 # Загрузчик network_infrastructure.csv (batch)
|   |       |-- kpi_loader.py                   # Загрузчик KPI (batch + incremental)
|   |       `-- telecom_raw_dag.py              # Модульный DAG слоя raw
|   |-- silver
|   |   `-- telecom_silver_dag
|   |       |-- dq_checks_loader.py             # 9 автопроверок и запись в quarantine.dq_checks_results
|   |       |-- events_silver_loader.py         # Валидация событий -> silver / quarantine
|   |       |-- infra_silver_loader.py          # Очистка и SCD1-обновление справочника
|   |       |-- kpi_silver_loader.py            # Валидация KPI -> silver / quarantine
|   |       `-- telecom_silver_dag.py           # Модульный DAG слоя silver + DQ
|   `-- telecom_full_pipeline_dag.py            # Единый сквозной DAG
|-- data                                        # Исходные и синтетические датасеты  
|   |-- Telecom_Network_Data_Data_Engineer.csv
|   |-- kpi_incremental_batch.csv
|   |-- network_events.json
|   `-- network_infrastructure.csv
|-- docker-compose.yml                          # Конфигурация PostgreSQL и Apache Airflow
|-- docs
|   |-- presentation.pdf                        # Презентация
|   `-- testing_report.md                       # Отчет по тестированию пайплайна
|-- requirements.txt                            # Фиксированные зависимости Python
|-- sql
|   |-- 01_raw_ddl.sql                          # DDL таблиц слоя raw и raw.srv_wf_settings
|   |-- 02_silver_quarantine_ddl.sql            # DDL слоёв silver, quarantine и dq_checks_results
|   |-- 03_gold_marts.sql                       # DDL витрин gold.tower_hour и gold.region_technology_day
|   |-- init_schemas.sql                        # Инициализация схем raw, silver, quarantine, gold
|   `-- validation_checks.sql                   # SQL-тест для верификации, аналитики и проверки идемпотентности


```

## 10. Команда 21

### Состав команды 21
- **Шевелев Игорь (тимлид)**
- **Бровинских Кирилл**
- **Гиндуллина Регина**
- **Паншина Татьяна**
