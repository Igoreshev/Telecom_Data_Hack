import logging
from pathlib import Path

import pendulum
from airflow.decorators import dag, task
from airflow.utils.task_group import TaskGroup
from sqlalchemy import text

from raw.raw_settings_repository import get_pg_engine
from raw.telecom_raw_dag.events_loader import EventsLoader
from raw.telecom_raw_dag.infra_loader import InfraLoader
from raw.telecom_raw_dag.kpi_loader import KpiLoader

from silver.telecom_silver_dag.dq_checks_loader import DqChecksLoader
from silver.telecom_silver_dag.events_silver_loader import EventsSilverLoader
from silver.telecom_silver_dag.infra_silver_loader import InfraSilverLoader
from silver.telecom_silver_dag.kpi_silver_loader import KpiSilverLoader

from gold.telecom_gold_dag.gold_loader import GoldLoader

log = logging.getLogger(__name__)


def _run_sql_file(path: str) -> None:
    engine = get_pg_engine()
    ddl_sql = Path(path).read_text(encoding="utf-8")
    with engine.begin() as conn:
        conn.execute(text(ddl_sql))


@dag(
    schedule_interval="@daily",
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    catchup=False,
    tags=["telecom", "full_pipeline"],
    is_paused_upon_creation=True,
)
def telecom_full_pipeline_dag():
    # RAW
    with TaskGroup(group_id="raw_layer") as raw_group:
        @task(task_id="init_raw_ddl")
        def init_raw_ddl():
            _run_sql_file("/opt/airflow/dags/sql/01_raw_ddl.sql")

        @task(task_id="infra_load")
        def load_infra():
            InfraLoader(get_pg_engine(), log).load_infra()

        @task(task_id="kpi_load")
        def load_kpi():
            KpiLoader(get_pg_engine(), log).load_kpi()

        @task(task_id="events_load")
        def load_events():
            EventsLoader(get_pg_engine(), log).load_events()

        init_raw_ddl() >> load_infra() >> load_kpi() >> load_events()

    # SILVER + QUARANTINE + DQ
    with TaskGroup(group_id="silver_dq_layer") as silver_group:
        @task(task_id="init_silver_ddl")
        def init_silver_ddl():
            _run_sql_file("/opt/airflow/dags/sql/02_silver_quarantine_ddl.sql")

        @task(task_id="infra_silver_load")
        def load_silver_infra():
            InfraSilverLoader(get_pg_engine(), log).load_infra()

        @task(task_id="kpi_silver_load")
        def load_silver_kpi():
            KpiSilverLoader(get_pg_engine(), log).load_kpi()

        @task(task_id="events_silver_load")
        def load_silver_events():
            EventsSilverLoader(get_pg_engine(), log).load_events()

        @task(task_id="dq_checks_run")
        def run_dq():
            DqChecksLoader(get_pg_engine(), log).run_checks()

        init_silver_ddl() >> load_silver_infra() >> load_silver_kpi() >> load_silver_events() >> run_dq()

    # GOLD
    with TaskGroup(group_id="gold_marts_layer") as gold_group:
        @task(task_id="init_gold_ddl")
        def init_gold_ddl():
            _run_sql_file("/opt/airflow/dags/sql/03_gold_marts.sql")

        @task(task_id="refresh_gold")
        def refresh_gold():
            GoldLoader(get_pg_engine(), log).refresh()

        init_gold_ddl() >> refresh_gold()

    raw_group >> silver_group >> gold_group


full_pipeline = telecom_full_pipeline_dag()