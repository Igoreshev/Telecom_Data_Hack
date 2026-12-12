from datetime import datetime, timezone
from logging import Logger
from pathlib import Path

import pandas as pd
from sqlalchemy import text

from raw.raw_settings_repository import RawSettingsRepository


class InfraLoader:
    WF_KEY = "raw_network_infrastructure_batch"
    FILE_PATH = Path("/opt/airflow/data/network_infrastructure.csv")

    def __init__(self, engine, log: Logger) -> None:
        self.engine = engine
        self.settings_repo = RawSettingsRepository()
        self.log = log

    def load_infra(self) -> None:
        df = pd.read_csv(self.FILE_PATH)
        df = df.loc[:, ~df.columns.str.startswith("Unnamed:")]

        loaded_at = datetime.now(timezone.utc)
        df["_source_file"] = self.FILE_PATH.name
        df["_load_mode"] = "batch"
        df["_loaded_at"] = loaded_at

        with self.engine.begin() as conn:
            conn.execute(text("TRUNCATE TABLE raw.network_infrastructure"))
            df.to_sql("network_infrastructure", conn, schema="raw", if_exists="append", index=False)
            self.settings_repo.save_setting(
                conn,
                self.WF_KEY,
                {"rows_loaded": len(df), "last_loaded_at": loaded_at.isoformat()},
            )

        self.log.info(f"Loaded {len(df)} rows into raw.network_infrastructure")
