import logging
from pathlib import Path

import pendulum
from airflow.decorators import dag, task
from airflow.exceptions import DagRunAlreadyExists
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from sqlalchemy import text

from raw.raw_settings_repository import get_pg_engine
from silver.telecom_silver_dag.dq_checks_loader import DqChecksLoader
from silver.telecom_silver_dag.events_silver_loader import EventsSilverLoader
from silver.telecom_silver_dag.infra_silver_loader import InfraSilverLoader
from silver.telecom_silver_dag.kpi_silver_loader import KpiSilverLoader

log = logging.getLogger(__name__)


class TriggerGoldOnce(TriggerDagRunOperator):
    """Повтор задачи не создаёт второй запуск для того же запуска Silver."""

    def execute(self, context):
        try:
            return super().execute(context)
        except DagRunAlreadyExists as exc:
            if exc.dag_run.run_id != self.trigger_run_id:
                raise
            self.log.info("Gold run %s already exists", self.trigger_run_id)


@dag(
    schedule_interval="@daily",
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    catchup=False,
    tags=["telecom", "silver", "dq", "quarantine"],
    is_paused_upon_creation=True,
)
def telecom_silver_dq_dag():
    @task(task_id="init_silver_ddl")
    def init_ddl():
        engine = get_pg_engine()
        ddl_sql = Path("/opt/airflow/dags/sql/02_silver_quarantine_ddl.sql").read_text(encoding="utf-8")
        with engine.begin() as conn:
            conn.execute(text(ddl_sql))
        log.info("Silver and Quarantine DDL initialized.")

    @task(task_id="infra_silver_load")
    def load_infra():
        InfraSilverLoader(get_pg_engine(), log).load_infra()

    @task(task_id="kpi_silver_load")
    def load_kpi():
        KpiSilverLoader(get_pg_engine(), log).load_kpi()

    @task(task_id="events_silver_load")
    def load_events():
        EventsSilverLoader(get_pg_engine(), log).load_events()

    @task(task_id="dq_checks_run")
    def run_dq():
        DqChecksLoader(get_pg_engine(), log).run_checks()

    ddl_task = init_ddl()
    infra_task = load_infra()
    kpi_task = load_kpi()
    events_task = load_events()
    dq_task = run_dq()
    trigger_gold = TriggerGoldOnce(
        task_id="trigger_gold",
        trigger_dag_id="telecom_gold_marts_dag",
        trigger_run_id="silver__{{ run_id }}",
        logical_date="{{ ts }}",
    )

    ddl_task >> infra_task >> kpi_task >> events_task >> dq_task >> trigger_gold


telecom_silver_dag = telecom_silver_dq_dag()
