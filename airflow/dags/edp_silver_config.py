"""Reads config/silver/*.json for the DAGs (no Airflow import, so tests can use it).

The Silver tables silver_gold loads, and the Bronze sources it waits for, are whatever the Silver
configs say: a new Silver table needs only a new config file. Sorted, so the DAG shape is stable.
"""
import json
import os
from pathlib import Path


def silver_configs():
    """[(table, bronze source)] from every config/silver/*.json, sorted by table name."""
    folder = Path(os.environ["EDP_SILVER_CONFIG_DIR"])
    found = sorted(
        (json.loads(p.read_text())["table"], json.loads(p.read_text())["dq"]["source"])
        for p in folder.glob("*.json")
    )
    if not found:  # fail closed: an empty list would build a DAG that loads nothing
        raise ValueError(f"no Silver configs in {folder}")
    return found


def silver_tables():
    return [table for table, _ in silver_configs()]


def bronze_sources():
    return sorted({source for _, source in silver_configs()})
