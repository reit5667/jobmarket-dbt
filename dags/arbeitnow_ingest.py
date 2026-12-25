"""Ежедневный снимок всей ленты Arbeitnow в raw.arbeitnow_jobs."""
import json
import time
from datetime import timedelta

import pendulum
import requests
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import dag, get_current_context, task

URL = "https://www.arbeitnow.com/api/job-board-api"
MAX_PAGES = 100  # предохранитель от бесконечной пагинации
RATE_LIMIT_PAUSE = 60  # секунд ждать после ответа 429

DDL = """
CREATE TABLE IF NOT EXISTS raw.arbeitnow_jobs (
    slug          text        NOT NULL,
    snapshot_date date        NOT NULL,
    payload       jsonb       NOT NULL,
    loaded_at     timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (slug, snapshot_date)
)
"""

UPSERT = """
INSERT INTO raw.arbeitnow_jobs (slug, snapshot_date, payload)
VALUES (%s, %s, %s::jsonb)
ON CONFLICT (slug, snapshot_date)
DO UPDATE SET payload = EXCLUDED.payload, loaded_at = now()
"""


@dag(
    schedule="0 6 * * *",
    start_date=pendulum.datetime(2026, 12, 25, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 3, "retry_delay": timedelta(minutes=5)},
    tags=["raw", "arbeitnow"],
)
def arbeitnow_ingest():
    @task
    def load():
        snapshot_date = get_current_context()["dag_run"].run_after.date()

        def fetch(page):
            for _ in range(5):
                resp = requests.get(
                    URL,
                    params={"page": page},
                    headers={"User-Agent": "jobmarket-dbt (personal research)"},
                    timeout=30,
                )
                if resp.status_code != 429:
                    break
                print(f"страница {page}: 429, ждём {RATE_LIMIT_PAUSE} с")
                time.sleep(RATE_LIMIT_PAUSE)
            resp.raise_for_status()
            return resp.json()["data"]

        # лента не отсортирована строго по дате, поэтому читаем до пустой страницы
        jobs = []
        for page in range(1, MAX_PAGES + 1):
            data = fetch(page)
            if not data:
                break
            jobs.extend(data)
            print(f"страница {page}: {len(data)} шт")
            time.sleep(3)
        else:
            raise ValueError(f"Лента длиннее {MAX_PAGES} страниц, снимок неполный")

        if not jobs:
            raise ValueError("Пустая лента, загрузку не засчитываем")

        rows = [
            (job["slug"], snapshot_date, json.dumps(job, ensure_ascii=False))
            for job in jobs
        ]
        hook = PostgresHook(postgres_conn_id="warehouse")
        conn = hook.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(DDL)
                cur.executemany(UPSERT, rows)
                cur.execute("SELECT snapshot_date, count(*) FROM raw.arbeitnow_jobs GROUP BY 1 ORDER BY 1")
                totals = cur.fetchall()
            conn.commit()
        finally:
            conn.close()
        for day, count in totals:
            print(f"в таблице за {day}: {count} строк")
        print(f"{snapshot_date}: получено {len(jobs)}, уникальных {len({r[0] for r in rows})}")

    load()


arbeitnow_ingest()
