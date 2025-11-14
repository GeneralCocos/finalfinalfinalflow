from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Dict, Optional

import requests
from airflow import DAG
from airflow.decorators import task
from airflow.providers.postgres.hooks.postgres import PostgresHook
from psycopg2.extras import Json

API_BASE_URL = "https://api.spacexdata.com/v4"
LATEST_LAUNCH_ENDPOINT = "launches/latest"

# Пишем сырые данные в БД spacex (RAW-слой)
# В env должен быть коннект:
# AIRFLOW_CONN_SPACEX_RAW=postgresql+psycopg2://spacex:spacex@spacex-postgres:5432/spacex
POSTGRES_CONN_ID = "spacex_raw"

TARGET_TABLE = "spacex_launch_snapshots"


def _build_headers() -> Dict[str, str]:
    return {
        "Accept": "application/json",
        "User-Agent": "airflow-spacex-ingest/1.0",
    }


def _parse_datetime(value: Optional[str]) -> Optional[datetime]:
    if not value:
        return None

    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None


@task
def fetch_latest_launch() -> Dict[str, Any]:
    """
    Таск ходит в публичный API SpaceX и возвращает JSON
    по последнему запуску.
    """
    response = requests.get(
        f"{API_BASE_URL}/{LATEST_LAUNCH_ENDPOINT}",
        headers=_build_headers(),
        timeout=30,
    )
    response.raise_for_status()
    return response.json()


@task
def load_launch_into_postgres(launch: Dict[str, Any]) -> None:
    """
    Таск создаёт таблицу spacex_launch_snapshots (если её нет)
    и делает UPSERT по launch_id в RAW-базу (spacex_raw).
    """
    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)

    # Создаём таблицу под сырые снапшоты запусков
    hook.run(
        f"""
        CREATE TABLE IF NOT EXISTS {TARGET_TABLE} (
            launch_id TEXT PRIMARY KEY,
            name TEXT NOT NULL,
            date_utc TIMESTAMPTZ,
            payload JSONB NOT NULL,
            fetched_at TIMESTAMPTZ NOT NULL
        )
        """
    )

    launch_id = launch.get("id")
    launch_name = launch.get("name") or "Unknown launch"
    launch_date = _parse_datetime(launch.get("date_utc"))
    fetched_at = datetime.now(timezone.utc)

    # UPSERT по launch_id
    hook.run(
        f"""
        INSERT INTO {TARGET_TABLE} (launch_id, name, date_utc, payload, fetched_at)
        VALUES (%s, %s, %s, %s, %s)
        ON CONFLICT (launch_id) DO UPDATE SET
            name = EXCLUDED.name,
            date_utc = EXCLUDED.date_utc,
            payload = EXCLUDED.payload,
            fetched_at = EXCLUDED.fetched_at
        """,
        parameters=(
            launch_id,
            launch_name,
            launch_date,
            Json(launch),
            fetched_at,
        ),
    )


default_args = {
    "owner": "airflow",
    "depends_on_past": False,
}

with DAG(
        dag_id="spacex_launch_to_postgres",
        description="Load the latest SpaceX launch metadata into RAW PostgreSQL (spacex) every minute",
        schedule_interval="* * * * *",  # каждую минуту
        start_date=datetime(2024, 1, 1),
        catchup=False,
        default_args=default_args,
        tags=["spacex", "postgres", "raw"],
) as dag:
    latest_launch = fetch_latest_launch()
    load_launch_into_postgres(latest_launch)
