from datetime import datetime, timezone
from logging import Logger
from pathlib import Path

import pandas as pd
from sqlalchemy import text

from raw.raw_settings_repository import RawSettingsRepository


class KpiLoader:
    WF_KEY_BATCH = "raw_network_kpi_batch"
    WF_KEY_INC = "raw_network_kpi_incremental"
    BATCH_FILE = Path("/opt/airflow/data/Telecom_Network_Data_Data_Engineer.csv")
    INC_FILE = Path("/opt/airflow/data/kpi_incremental_batch.csv")

    def __init__(self, engine, log: Logger) -> None:
        self.engine = engine
        self.settings_repo = RawSettingsRepository()
        self.log = log

    def load_kpi(self) -> None:
        df_batch = pd.read_csv(self.BATCH_FILE)
        df_inc = pd.read_csv(self.INC_FILE)
        loaded_at = datetime.now(timezone.utc)

        df_batch["_source_file"] = self.BATCH_FILE.name
        df_batch["_load_mode"] = "batch"
        df_batch["_loaded_at"] = loaded_at

        df_inc["_source_file"] = self.INC_FILE.name
        df_inc["_load_mode"] = "incremental"
        df_inc["_loaded_at"] = loaded_at

        with self.engine.begin() as conn:
            # полная загрузка основного батча
            conn.execute(text("TRUNCATE TABLE raw.network_kpi"))
            df_batch.to_sql("network_kpi", conn, schema="raw", if_exists="append", index=False)
            self.settings_repo.save_setting(
                conn,
                self.WF_KEY_BATCH,
                {"rows_loaded": len(df_batch), "last_loaded_at": loaded_at.isoformat()},
            )

            # инкрементальная дозагрузка
            conn.execute(
                text("DELETE FROM raw.network_kpi WHERE _source_file = :src"),
                {"src": self.INC_FILE.name},
            )
            df_inc.to_sql("network_kpi", conn, schema="raw", if_exists="append", index=False)
            self.settings_repo.save_setting(
                conn,
                self.WF_KEY_INC,
                {"rows_loaded": len(df_inc), "last_loaded_at": loaded_at.isoformat()},
            )

        self.log.info(f"Loaded {len(df_batch)} batch + {len(df_inc)} incremental rows into raw.network_kpi")
