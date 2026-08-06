from __future__ import annotations

import json
import logging
from typing import Any

import pendulum
from airflow.decorators import dag, task
from airflow.exceptions import AirflowFailException
from airflow.operators.python import get_current_context


DAG_ID = "ceph_incident_collect"
EXPECTED_ALERT = "CephBlueStoreSlowOpDetected"


@dag(
    dag_id=DAG_ID,
    description="Collect diagnostic data after a Ceph BlueStore slow operation alert",
    schedule=None,
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    is_paused_upon_creation=False,
    max_active_runs=3,
    tags=["ceph", "incident", "monitoring"],
)
def ceph_incident_collect():
    @task(task_id="validate_and_log_alert")
    def validate_and_log_alert() -> dict[str, Any]:
        context = get_current_context()
        dag_run = context["dag_run"]
        conf = dict(dag_run.conf or {})

        required_fields = [
            "alertname",
            "namespace",
            "pod",
            "incident_time",
            "fingerprint",
        ]

        missing_fields = [
            field for field in required_fields if not conf.get(field)
        ]

        if missing_fields:
            raise AirflowFailException(
                f"Required fields are missing: {', '.join(missing_fields)}"
            )

        if conf["alertname"] != EXPECTED_ALERT:
            raise AirflowFailException(
                f"Unexpected alertname: {conf['alertname']}"
            )

        logging.info(
            "Ceph incident alert received:\n%s",
            json.dumps(conf, indent=2, ensure_ascii=False),
        )

        return conf

    validate_and_log_alert()


ceph_incident_collect()