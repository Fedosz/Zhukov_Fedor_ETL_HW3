from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime
import pandas as pd

TABLE = "data"

def full_load():
    df = pd.read_csv("/opt/airflow/data/clean_data.csv")

    df = df.rename(columns={
        "room_id/id": "room_id",
        "out/in": "out_in",
    })
    df["noted_date"] = pd.to_datetime(df["noted_date"]).dt.date

    hook = PostgresHook(postgres_conn_id="target_postgres")

    hook.run(f"DROP TABLE IF EXISTS {TABLE};")
    hook.run(f"""
        CREATE TABLE {TABLE} (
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
        cur.execute(f"INSERT INTO {TABLE} (id, room_id, noted_date, temp, out_in) VALUES " + args_str)
        conn.commit()

    cur.close()
    conn.close()

with DAG(
    dag_id="load_full",
    start_date=datetime(2026, 1, 1),
    schedule_interval=None,
    catchup=False,
) as dag:
    PythonOperator(
        task_id="full_load",
        python_callable=full_load,
    )
