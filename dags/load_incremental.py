from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime, date, timedelta
import pandas as pd

TABLE = "data"
N_DAYS = 3

def incremental_load():
    df = pd.read_csv("/opt/airflow/data/clean_data.csv")

    df = df.rename(columns={
        "room_id/id": "room_id",
        "out/in": "out_in",
    })
    df["noted_date"] = pd.to_datetime(df["noted_date"]).dt.date

    cutoff = date.today() - timedelta(days=N_DAYS)
    df = df[df["noted_date"] >= cutoff]

    hook = PostgresHook(postgres_conn_id="target_postgres")

    hook.run(f"""
        CREATE TABLE IF NOT EXISTS {TABLE} (
            id TEXT PRIMARY KEY,
            room_id TEXT,
            noted_date DATE,
            temp NUMERIC,
            out_in TEXT
        );
    """)

    conn = hook.get_conn()
    cur = conn.cursor()

    rows = list(df[["id", "room_id", "noted_date", "temp", "out_in"]].itertuples(index=False, name=None))
    if rows:
        args_str = ",".join(cur.mogrify("(%s,%s,%s,%s,%s)", r).decode("utf-8") for r in rows)
        cur.execute(
            f"""
            INSERT INTO {TABLE} (id, room_id, noted_date, temp, out_in)
            VALUES {args_str}
            ON CONFLICT (id) DO NOTHING;
            """
        )
        conn.commit()

    cur.close()
    conn.close()

with DAG(
    dag_id="load_incremental",
    start_date=datetime(2026, 1, 1),
    schedule_interval="@daily",
    catchup=False,
) as dag:
    PythonOperator(
        task_id="incremental_load",
        python_callable=incremental_load,
    )
