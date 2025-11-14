from __future__ import annotations
from datetime import datetime, timedelta
from typing import List, Dict, Any

import pandas as pd

from airflow import DAG
from airflow.decorators import task
from airflow.providers.trino.hooks.trino import TrinoHook
from airflow.providers.postgres.hooks.postgres import PostgresHook

TRINO_CONN_ID = "trino_default"
RAW_POSTGRES_CONN_ID = "spacex_raw"
DWH_POSTGRES_CONN_ID = "spacex_dwh"

default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
        dag_id="trino_to_postgres_launches_enriched",
        description="Read SpaceX snapshots via Trino, enrich and load to DWH Postgres",
        start_date=datetime(2025, 1, 1),
        schedule="*/2 * * * *",
        catchup=False,
        tags=["trino", "transform", "postgres", "dwh"],
        default_args=default_args,
) as dag:

    @task
    def ensure_target_table() -> None:
        sql = """
        CREATE TABLE IF NOT EXISTS launches_enriched (
            id TEXT PRIMARY KEY,
            date_utc TIMESTAMPTZ,
            year INT,
            success BOOLEAN,
            success_label TEXT,
            rocket_id TEXT,
            rocket_name TEXT,
            launchpad_id TEXT
        );

        CREATE INDEX IF NOT EXISTS idx_launches_enriched_year
        ON launches_enriched(year);
        """
        PostgresHook(postgres_conn_id=DWH_POSTGRES_CONN_ID).run(sql)

    @task
    def extract_from_trino() -> List[Dict[str, Any]]:
        th = TrinoHook(trino_conn_id=TRINO_CONN_ID)
        sql = """
        SELECT
          launch_id AS id,
          date_utc,
          json_extract_scalar(payload, '$.success') AS success_raw,
          json_extract_scalar(payload, '$.rocket') AS rocket_id,
          json_extract_scalar(payload, '$.launchpad') AS launchpad_id
        FROM postgresql.public.spacex_launch_snapshots
        """
        df = th.get_pandas_df(sql)
        df["date_utc"] = df["date_utc"].astype(str)
        return df.to_dict(orient="records")

    @task
    def transform(raw_records: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        if not raw_records:
            return []

        df = pd.DataFrame(raw_records)
        df["date_utc"] = pd.to_datetime(df["date_utc"], utc=True, errors="coerce")
        df["year"] = df["date_utc"].dt.year

        def parse_success(v):
            if pd.isna(v):
                return None
            if isinstance(v, bool):
                return v
            if isinstance(v, (int, float)):
                return bool(int(v))
            if isinstance(v, str):
                vv = v.strip().lower()
                if vv in ("true", "t", "1", "yes"):
                    return True
                if vv in ("false", "f", "0", "no"):
                    return False
            return None

        df["success"] = df["success_raw"].apply(parse_success)

        def make_success_label(v):
            if v is True:
                return "SUCCESS"
            if v is False:
                return "FAILURE"
            return "UNKNOWN"

        df["success_label"] = df["success"].apply(make_success_label)
        df["rocket_name"] = None

        for col in ["rocket_id", "launchpad_id"]:
            if col not in df.columns:
                df[col] = None
            else:
                df[col] = df[col].where(~df[col].isna(), None)

        out = df[
            [
                "id",
                "date_utc",
                "year",
                "success",
                "success_label",
                "rocket_id",
                "rocket_name",
                "launchpad_id",
            ]
        ].drop_duplicates(subset=["id"])

        out["date_utc"] = out["date_utc"].astype(str)
        return out.to_dict(orient="records")

    @task
    def load_to_postgres(records: List[Dict[str, Any]]) -> None:
        if not records:
            return

        upsert_sql = """
        INSERT INTO launches_enriched
        (id, date_utc, year, success, success_label, rocket_id, rocket_name, launchpad_id)
        VALUES (%(id)s, %(date_utc)s, %(year)s, %(success)s, %(success_label)s, %(rocket_id)s, %(rocket_name)s, %(launchpad_id)s)
        ON CONFLICT (id) DO UPDATE SET
          date_utc = EXCLUDED.date_utc,
          year = EXCLUDED.year,
          success = EXCLUDED.success,
          success_label = EXCLUDED.success_label,
          rocket_id = EXCLUDED.rocket_id,
          rocket_name = EXCLUDED.rocket_name,
          launchpad_id = EXCLUDED.launchpad_id
        """

        hook = PostgresHook(postgres_conn_id=DWH_POSTGRES_CONN_ID)
        conn = hook.get_conn()
        cur = conn.cursor()

        for rec in records:
            cur.execute(upsert_sql, rec)

        conn.commit()
        cur.close()
        conn.close()

    ensure_target_table() >> load_to_postgres(transform(extract_from_trino()))
