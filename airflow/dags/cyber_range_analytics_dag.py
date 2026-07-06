import os
from datetime import datetime

import clickhouse_connect
from airflow.decorators import dag, task
from airflow.operators.bash import BashOperator


CLICKHOUSE_HOST = os.environ["CLICKHOUSE_HOST"]
CLICKHOUSE_PORT = os.environ["CLICKHOUSE_PORT"]
CLICKHOUSE_USER = os.environ["CLICKHOUSE_USER"]
CLICKHOUSE_PASSWORD = os.environ["CLICKHOUSE_PASSWORD"]

def get_clickhouse_client():
    return clickhouse_connect.get_client(
        host=CLICKHOUSE_HOST,
        port=CLICKHOUSE_PORT,
        username=CLICKHOUSE_USER,
        password=CLICKHOUSE_PASSWORD,
    )


@dag(
    dag_id="cyber_range_analytics",
    description="Run dbt models/tests and basic quality checks for the cyber range platform.",
    start_date=datetime(2026, 1, 1),
    schedule="@hourly",
    catchup=False,
    tags=["kafka", "clickhouse", "dbt", "cyber-range"],
)
def cyber_range_analytics():
    @task
    def check_raw_events():
        client = get_clickhouse_client()
        count = client.query("SELECT count() FROM cyber_range.raw_user_events").result_rows[0][0]
        print(f"raw_user_events rows: {count}")
        if count == 0:
            raise ValueError("No raw events found in ClickHouse.")

    run_dbt_build = BashOperator(
        task_id="run_dbt_build",
        bash_command="cd /opt/airflow/dbt && dbt build --profiles-dir profiles",
    )

    @task
    def check_dead_letters():
        client = get_clickhouse_client()
        count = client.query("SELECT count() FROM cyber_range.dead_letter_events").result_rows[0][0]
        print(f"dead_letter_events rows: {count}")

    @task
    def show_top_teams():
        client = get_clickhouse_client()
        rows = client.query(
            """
            SELECT team_id, total_score, active_users
            FROM cyber_range.agg_team_leaderboard
            ORDER BY total_score DESC
            LIMIT 10
            """
        ).result_rows
        for row in rows:
            print(row)

    check_raw_events() >> run_dbt_build >> check_dead_letters() >> show_top_teams()


cyber_range_analytics()
