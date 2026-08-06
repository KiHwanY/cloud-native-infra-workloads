from __future__ import annotations

import hashlib
import hmac
import logging
import os
import re
from typing import Any

from airflow.api.common.trigger_dag import trigger_dag
from airflow.exceptions import DagNotFound, DagRunAlreadyExists
from airflow.plugins_manager import AirflowPlugin
from airflow.www.app import csrf
from flask import Blueprint, jsonify, request


DAG_ID = "ceph_incident_collect"
EXPECTED_ALERT = "CephBlueStoreSlowOpDetected"
TOKEN_ENV_NAME = "CEPH_ALERT_WEBHOOK_TOKEN"

logger = logging.getLogger(__name__)

ceph_alert_blueprint = Blueprint(
    "ceph_alert_receiver",
    __name__,
    url_prefix="/ceph-alert",
)


def _check_bearer_token() -> bool:
    """
    CEPH_ALERT_WEBHOOK_TOKEN 환경변수가 설정된 경우에만
    Authorization: Bearer <token> 헤더를 검증한다.

    현재 테스트 중 환경변수가 없다면 검증을 건너뛴다.
    운영 연결 전에는 반드시 Secret으로 토큰을 설정해야 한다.
    """
    expected_token = os.environ.get(TOKEN_ENV_NAME)

    if not expected_token:
        logger.warning(
            "%s is not configured. Webhook authentication is disabled.",
            TOKEN_ENV_NAME,
        )
        return True

    authorization = request.headers.get("Authorization", "")

    if not authorization.startswith("Bearer "):
        return False

    provided_token = authorization.removeprefix("Bearer ").strip()

    return hmac.compare_digest(provided_token, expected_token)


def _make_fingerprint(alert: dict[str, Any]) -> str:
    """
    Alertmanager fingerprint가 없다면 Alert 내용을 이용해
    재현 가능한 fingerprint를 만든다.
    """
    fingerprint = str(alert.get("fingerprint") or "").strip()

    if fingerprint:
        return fingerprint

    labels = alert.get("labels") or {}

    source = "|".join(
        [
            str(labels.get("alertname", "")),
            str(labels.get("namespace", "")),
            str(labels.get("pod", "")),
            str(alert.get("startsAt", "")),
        ]
    )

    return hashlib.sha256(source.encode("utf-8")).hexdigest()[:24]


def _make_run_id(fingerprint: str) -> str:
    """
    동일 Alert 재전송 시 같은 run_id가 생성되도록 한다.
    """
    safe_fingerprint = re.sub(
        r"[^A-Za-z0-9_.-]",
        "-",
        fingerprint,
    )

    return f"ceph-slowop-{safe_fingerprint}"[:250]


def _extract_conf(alert: dict[str, Any]) -> dict[str, Any]:
    labels = alert.get("labels") or {}
    annotations = alert.get("annotations") or {}

    fingerprint = _make_fingerprint(alert)

    return {
        "alertname": labels.get("alertname"),
        "namespace": labels.get("namespace"),
        "pod": labels.get("pod"),
        "severity": labels.get("severity"),
        "source": labels.get("source"),
        "component": labels.get("component"),
        "auto_collect": labels.get("auto_collect"),
        "incident_time": alert.get("startsAt"),
        "fingerprint": fingerprint,
        "summary": annotations.get("summary"),
        "description": annotations.get("description"),
        "generator_url": alert.get("generatorURL"),
    }


@ceph_alert_blueprint.route("/alerts", methods=["POST"])
@csrf.exempt
def receive_ceph_alert():
    if not _check_bearer_token():
        return jsonify(
            {
                "status": "unauthorized",
                "message": "Invalid or missing bearer token",
            }
        ), 401

    payload = request.get_json(silent=True)

    if not isinstance(payload, dict):
        return jsonify(
            {
                "status": "invalid_request",
                "message": "JSON object is required",
            }
        ), 400

    if payload.get("status") != "firing":
        return jsonify(
            {
                "status": "ignored",
                "reason": "Alertmanager status is not firing",
            }
        ), 200

    alerts = payload.get("alerts")

    if not isinstance(alerts, list):
        return jsonify(
            {
                "status": "invalid_request",
                "message": "alerts must be a list",
            }
        ), 400

    triggered_runs: list[dict[str, Any]] = []
    duplicate_runs: list[dict[str, Any]] = []
    ignored_alerts: list[dict[str, Any]] = []

    for alert in alerts:
        if not isinstance(alert, dict):
            continue

        labels = alert.get("labels") or {}
        alertname = labels.get("alertname")
        auto_collect = labels.get("auto_collect")

        if (
            alertname != EXPECTED_ALERT
            or auto_collect != "true"
        ):
            ignored_alerts.append(
                {
                    "alertname": alertname,
                    "reason": "Alert does not match collection conditions",
                }
            )
            continue

        conf = _extract_conf(alert)
        run_id = _make_run_id(conf["fingerprint"])

        try:
            dag_run = trigger_dag(
                dag_id=DAG_ID,
                run_id=run_id,
                conf=conf,
                replace_microseconds=False,
            )

            triggered_runs.append(
                {
                    "dag_id": DAG_ID,
                    "run_id": dag_run.run_id if dag_run else run_id,
                    "pod": conf["pod"],
                }
            )

            logger.info(
                "Triggered DAG %s with run_id=%s",
                DAG_ID,
                run_id,
            )

        except DagRunAlreadyExists:
            duplicate_runs.append(
                {
                    "dag_id": DAG_ID,
                    "run_id": run_id,
                    "pod": conf["pod"],
                }
            )

            logger.info(
                "DAG run already exists: dag_id=%s run_id=%s",
                DAG_ID,
                run_id,
            )

        except DagNotFound:
            logger.exception("DAG not found: %s", DAG_ID)

            return jsonify(
                {
                    "status": "error",
                    "message": f"DAG not found: {DAG_ID}",
                }
            ), 503

        except Exception:
            logger.exception(
                "Failed to trigger DAG: dag_id=%s run_id=%s",
                DAG_ID,
                run_id,
            )

            return jsonify(
                {
                    "status": "error",
                    "message": "Failed to trigger DAG",
                    "run_id": run_id,
                }
            ), 500

    if not triggered_runs and not duplicate_runs:
        return jsonify(
            {
                "status": "ignored",
                "triggered_runs": [],
                "duplicate_runs": [],
                "ignored_alerts": ignored_alerts,
            }
        ), 200

    return jsonify(
        {
            "status": "accepted",
            "triggered_runs": triggered_runs,
            "duplicate_runs": duplicate_runs,
            "ignored_alerts": ignored_alerts,
        }
    ), 202


class CephAlertReceiverPlugin(AirflowPlugin):
    name = "ceph_alert_receiver"
    flask_blueprints = [ceph_alert_blueprint]