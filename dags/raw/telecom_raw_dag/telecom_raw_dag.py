import logging
from pathlib import Path

import pendulum
from airflow.decorators import dag, task
from sqlalchemy import text

from raw.raw_settings_repository import get_pg_engine
from raw.telecom_raw_dag.events_loader import EventsLoader
from raw.telecom_raw_dag.infra_loader import InfraLoader
from raw.telecom_raw_dag.kpi_loader import KpiLoader

log = logging.getLogger(__name__)


@dag(
    schedule_interval="@daily",
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    catchup=False,
    tags=["telecom", "raw"],
    is_paused_upon_creation=True,
)
def telecom_raw_load_dag():
    @task(task_id="init_raw_ddl")
    def init_ddl():
        engine = get_pg_engine()
        ddl_sql = Path("/opt/airflow/dags/sql/01_raw_ddl.sql").read_text(encoding="utf-8")
        with engine.begin() as conn:
            conn.execute(text(ddl_sql))
        log.info("Raw DDL initialized.")

    @task(task_id="infra_load")
    def load_infra():
        loader = InfraLoader(get_pg_engine(), log)
        loader.load_infra()

    @task(task_id="kpi_load")
    def load_kpi():
        loader = KpiLoader(get_pg_engine(), log)
        loader.load_kpi()

    @task(task_id="events_load")
    def load_events():
        loader = EventsLoader(get_pg_engine(), log)
        loader.load_events()

    ddl_task = init_ddl()
    infra_task = load_infra()
    kpi_task = load_kpi()
    events_task = load_events()

    ddl_task >> infra_task >> kpi_task >> events_task


telecom_raw_dag = telecom_raw_load_dag()
