import json
from datetime import datetime, timezone
from logging import Logger
from pathlib import Path

import pandas as pd
from sqlalchemy import text

from raw.raw_settings_repository import RawSettingsRepository


class EventsLoader:
    WF_KEY = "raw_network_events_json"
    FILE_PATH = Path("/opt/airflow/data/network_events.json")

    def __init__(self, engine, log: Logger) -> None:
        self.engine = engine
        self.settings_repo = RawSettingsRepository()
        self.log = log

    def load_events(self) -> None:
        with open(self.FILE_PATH, "r", encoding="utf-8") as f:
            df = pd.DataFrame(json.load(f))

        loaded_at = datetime.now(timezone.utc)
        df["_source_file"] = self.FILE_PATH.name
        df["_load_mode"] = "incremental"
        df["_loaded_at"] = loaded_at

        with self.engine.begin() as conn:
            conn.execute(
                text("DELETE FROM raw.network_events WHERE _source_file = :src"),
                {"src": self.FILE_PATH.name},
            )
            df.to_sql("network_events", conn, schema="raw", if_exists="append", index=False)
            self.settings_repo.save_setting(
                conn,
                self.WF_KEY,
                {"rows_loaded": len(df), "last_loaded_at": loaded_at.isoformat()},
            )

        self.log.info(f"Loaded {len(df)} rows into raw.network_events")
