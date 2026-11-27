"""Stable hostname for Airflow LocalExecutor task log retrieval."""

from __future__ import annotations

import os
import socket


def task_log_hostname() -> str:
    """Return the Compose DNS name of the scheduler hosting LocalExecutor logs."""
    return os.environ.get("AIRFLOW_TASK_LOG_HOSTNAME", "airflow-scheduler") or socket.getfqdn()
