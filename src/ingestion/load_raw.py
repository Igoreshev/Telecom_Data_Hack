import json
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
from sqlalchemy import create_engine, text

from src.config import DATABASE_URL, get_logger

logger = get_logger("load_raw")

DATA_DIR = Path("data")
DDL_FILE = Path("sql/01_raw_ddl.sql")

SOURCES_CONFIG = [
    {
        "workflow_key": "raw_network_infrastructure_batch",
        "file_path": DATA_DIR / "network_infrastructure.csv",
        "file_format": "csv",
        "table_name": "network_infrastructure",
        "load_mode": "batch",
    },
    {
        "workflow_key": "raw_network_kpi_batch",
        "file_path": DATA_DIR / "Telecom_Network_Data_Data_Engineer.csv",
        "file_format": "csv",
        "table_name": "network_kpi",
        "load_mode": "batch",
    },
    {
        "workflow_key": "raw_network_kpi_incremental",
        "file_path": DATA_DIR / "kpi_incremental_batch.csv",
        "file_format": "csv",
        "table_name": "network_kpi",
        "load_mode": "incremental",
    },
    {
        "workflow_key": "raw_network_events_json",
        "file_path": DATA_DIR / "network_events.json",
        "file_format": "json",
        "table_name": "network_events",
        "load_mode": "incremental",
    },
]

def check_all_files_exist(sources: list[dict]) -> None:
    """Критичная проверка наличия всех файлов до начала загрузки (аналог FileSensor)."""
    missing = [str(s["file_path"]) for s in sources if not s["file_path"].exists()]
    if missing:
        msg = f"Критичная ошибка DQ (наличие файлов): не найдены файлы {missing}. Загрузка остановлена."
        logger.error(msg)
        raise FileNotFoundError(msg)
    logger.info(f"[CHECK] Все {len(sources)} исходных файлов на месте.")


def init_raw_tables(engine) -> None:
    """Применяет DDL для создания таблиц слоя raw и служебной srv_wf_settings."""
    ddl_sql = DDL_FILE.read_text(encoding="utf-8")
    with engine.begin() as conn:
        conn.execute(text(ddl_sql))
    logger.info(f"[DDL] Схема таблиц raw проверена/инициализирована из {DDL_FILE}.")


def read_source_file(file_path: Path, file_format: str) -> pd.DataFrame:
    if file_format == "csv":
        df = pd.read_csv(file_path)
        return df.loc[:, ~df.columns.str.startswith("Unnamed:")]
    if file_format == "json":
        with open(file_path, "r", encoding="utf-8") as f:
            return pd.DataFrame(json.load(f))
    raise ValueError(f"Неподдерживаемый формат файла: {file_format}")


def load_file_to_raw(engine, cfg: dict) -> None:
    """Универсальный загрузчик: очистка старого среза + вставка + запись курсора в одной транзакции."""
    file_path: Path = cfg["file_path"]
    table_name: str = cfg["table_name"]
    load_mode: str = cfg["load_mode"]
    workflow_key: str = cfg["workflow_key"]

    df = read_source_file(file_path, cfg["file_format"])
    loaded_at = datetime.now(timezone.utc)

    df["_source_file"] = file_path.name
    df["_load_mode"] = load_mode
    df["_loaded_at"] = loaded_at

    wf_settings = {
        "source_file": file_path.name,
        "table_name": f"raw.{table_name}",
        "load_mode": load_mode,
        "rows_loaded": len(df),
        "last_loaded_at": loaded_at.isoformat(),
    }

    # Единая транзакция: идемпотентное удаление -> вставка данных -> обновление srv_wf_settings
    with engine.begin() as conn:
        if load_mode == "batch":
            conn.execute(text(f'TRUNCATE TABLE raw."{table_name}"'))
        else:
            conn.execute(
                text(f'DELETE FROM raw."{table_name}" WHERE _source_file = :src'),
                {"src": file_path.name},
            )

        df.to_sql(table_name, conn, schema="raw", if_exists="append", index=False)

        conn.execute(
            text(
                """
                INSERT INTO raw.srv_wf_settings (workflow_key, workflow_settings, updated_at)
                VALUES (:wf_key, CAST(:wf_settings AS JSONB), :updated_at)
                ON CONFLICT (workflow_key) DO UPDATE
                SET workflow_settings = EXCLUDED.workflow_settings,
                    updated_at = EXCLUDED.updated_at
                """
            ),
            {
                "wf_key": workflow_key,
                "wf_settings": json.dumps(wf_settings, ensure_ascii=False),
                "updated_at": loaded_at,
            },
        )

    logger.info(
        f"[{load_mode.upper()}] {file_path.name} -> raw.{table_name}: загружено {len(df)} строк (транзакция зафиксирована)"
    )


def run_ingestion() -> None:
    logger.info("=== Старт загрузки данных в слой RAW ===")
    check_all_files_exist(SOURCES_CONFIG)

    engine = create_engine(DATABASE_URL)
    init_raw_tables(engine)

    for cfg in SOURCES_CONFIG:
        load_file_to_raw(engine, cfg)

    logger.info("=== Загрузка в слой RAW успешно завершена ===")


if __name__ == "__main__":
    run_ingestion()



