import logging
from pathlib import Path

import pendulum
from airflow.decorators import dag, task
from sqlalchemy import text

from raw.raw_settings_repository import get_pg_engine
from gold.telecom_gold_dag.gold_loader import GoldLoader

log = logging.getLogger(__name__)


@dag(
    schedule_interval=None,
    start_date=pendulum.datetime(2025, 1, 1, tz='UTC'),
    catchup=False,
    tags=['telecom', 'gold'],
    is_paused_upon_creation=False,
)
def telecom_gold_marts_dag():
    @task(task_id='init_gold_ddl')
    def init_ddl():
        ddl = Path('/opt/airflow/dags/sql/03_gold_marts.sql').read_text(encoding='utf-8')
        with get_pg_engine().begin() as conn:
            conn.execute(text(ddl))

    @task(task_id='refresh_gold')
    def refresh():
        GoldLoader(get_pg_engine(), log).refresh()

    init_ddl() >> refresh()


telecom_gold_dag = telecom_gold_marts_dag()
