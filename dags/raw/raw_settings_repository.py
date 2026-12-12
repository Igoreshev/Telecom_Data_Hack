import json
from datetime import datetime, timezone
from typing import Dict, Optional

from airflow.hooks.base import BaseHook
from sqlalchemy import create_engine, text


def get_pg_engine(conn_id: str = "conn_pg"):
    conn = BaseHook.get_connection(conn_id)
    url = f"postgresql+psycopg2://{conn.login}:{conn.password}@{conn.host}:{conn.port}/{conn.schema}"
    return create_engine(url)


class RawSettingsRepository:
    def get_setting(self, conn, etl_key: str) -> Optional[Dict]:
        res = conn.execute(
            text("SELECT workflow_settings FROM raw.srv_wf_settings WHERE workflow_key = :key"),
            {"key": etl_key},
        ).fetchone()
        return res[0] if res else None

    def save_setting(self, conn, workflow_key: str, workflow_settings: Dict) -> None:
        conn.execute(
            text(
                """
                INSERT INTO raw.srv_wf_settings (workflow_key, workflow_settings, updated_at)
                VALUES (:key, CAST(:settings AS JSONB), :updated_at)
                ON CONFLICT (workflow_key) DO UPDATE
                SET workflow_settings = EXCLUDED.workflow_settings,
                    updated_at = EXCLUDED.updated_at;
                """
            ),
            {
                "key": workflow_key,
                "settings": json.dumps(workflow_settings, ensure_ascii=False),
                "updated_at": datetime.now(timezone.utc),
            },
        )
