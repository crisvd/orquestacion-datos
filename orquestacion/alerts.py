"""Alerts on failed runs: what failed and where, never the data that was being processed.

Written to a JSON-lines file (always) and posted to ALERT_WEBHOOK_URL (optional, any Slack/Teams/Discord-compatible incoming
webhook). The alert carries the job, step, partition and error TYPE and a short message; payloads and values stay in the run
logs behind the orchestrator's login.
"""
from __future__ import annotations

import json
import os
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable

MAX_MESSAGE = 300


def build_alert(*, run_id: str, job_name: str, step_key: str | None, partition: str | None, error_type: str, message: str) -> dict:
    return {"ts": datetime.now(timezone.utc).isoformat(timespec="seconds"), "run_id": run_id, "job": job_name, "step": step_key,
            "partition": partition, "error_type": error_type, "message": message.replace("\n", " ")[:MAX_MESSAGE]}


def post(url: str, payload: dict) -> None:
    req = urllib.request.Request(url, json.dumps({"text": f"[orquestacion] {payload['job']} / {payload['step']} failed (partition {payload['partition']}): {payload['error_type']}"}).encode(),
                                 {"Content-Type": "application/json"})
    urllib.request.urlopen(req, timeout=10).read()


def deliver(alert: dict, *, path: Path | None = None, webhook: str | None = None, poster: Callable = post) -> None:
    path = path or Path(os.environ.get("ORQ_ALERT_FILE", "alerts/alerts.jsonl"))
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8", newline="\n") as f:
        f.write(json.dumps(alert, ensure_ascii=False) + "\n")
    url = webhook if webhook is not None else os.environ.get("ALERT_WEBHOOK_URL")
    if url:
        try:
            poster(url, alert)
        except Exception:      # an alerting failure must not hide the original failure or crash the sensor
            pass
