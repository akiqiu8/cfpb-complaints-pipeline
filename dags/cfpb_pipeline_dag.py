"""
CFPB Consumer Complaints pipeline.

    create_tables -> extract_load_cfpb -> dbt_seed -> dbt_run -> dbt_test -> verify_snowflake

* create_tables      : CREATE ... IF NOT EXISTS for the raw layer (safe to run every time).
* extract_load_cfpb  : CFPB API -> Snowflake RAW. The window is chosen automatically from RAW.LOAD_AUDIT:
                       the first run backfills from CFPB_START_DATE, later runs re-pull the last
                       CFPB_LOOKBACK_DAYS (30) days and MERGE on complaint_id.
* dbt_seed/run/test  : build the staging view, star schema and marts in ANALYTICS, then run data tests
                       (a failing test fails the DAG = data-quality gate).
* verify_snowflake   : sanity checks raw vs. fact row counts and logs a summary.

All Snowflake settings come from environment variables defined in .env (see .env.example).
Heavy imports happen inside the task callables to keep DAG parsing fast.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator

DBT_DIR = "/usr/local/airflow/include/cfpb_dbt"
DBT_CMD = f"cd {DBT_DIR} && dbt {{command}} --profiles-dir . --target dev"

default_args = {
    "owner": "cfpb-pipeline",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


def _create_tables():
    from include.scripts.cfpb_pipeline import connect_and_prepare

    connect_and_prepare().close()


def _extract_load(**context):
    import logging

    from include.scripts.cfpb_pipeline import run

    logging.getLogger("cfpb_pipeline").setLevel(logging.INFO)
    # The return value (a small JSON-serialisable summary) is stored in XCom.
    return run(run_id=context["run_id"])


def _verify(**context):
    from include.scripts.cfpb_pipeline import database_name, get_snowflake_connection

    db = database_name()
    conn = get_snowflake_connection()
    try:
        cur = conn.cursor()
        cur.execute(f"SELECT COUNT(*) FROM {db}.RAW.RAW_COMPLAINTS")
        raw_rows = cur.fetchone()[0]
        cur.execute(
            f"""SELECT COUNT(*), MIN(date_received), MAX(date_received), COUNT(DISTINCT company_key)
                FROM {db}.ANALYTICS.FCT_COMPLAINTS"""
        )
        fct_rows, min_date, max_date, companies = cur.fetchone()
        cur.execute(
            f"""SELECT window_start, window_end, expected_rows, loaded_rows
                FROM {db}.RAW.LOAD_AUDIT ORDER BY loaded_at DESC LIMIT 5"""
        )
        recent_loads = cur.fetchall()
    finally:
        conn.close()

    print("=" * 60)
    print("VERIFICATION RESULTS")
    print(f"Raw complaints        : {raw_rows:,}")
    print(f"Fact complaints       : {fct_rows:,}")
    print(f"Date range            : {min_date} .. {max_date}")
    print(f"Distinct companies    : {companies:,}")
    print("Most recent load windows (start, end, expected, loaded):")
    for row in recent_loads:
        print(f"   {row}")
    print("=" * 60)

    if fct_rows == 0:
        raise ValueError("FCT_COMPLAINTS is empty")
    if fct_rows != raw_rows:
        raise ValueError(f"Row count mismatch: raw={raw_rows:,} fact={fct_rows:,}")
    return {"raw_rows": raw_rows, "fct_rows": fct_rows,
            "min_date": str(min_date), "max_date": str(max_date)}


with DAG(
    dag_id="cfpb_complaints_pipeline",
    description="CFPB API -> Snowflake RAW -> dbt (staging, star schema, marts) -> verify",
    # CFPB refreshes its data around noon US Eastern; run daily at 18:00 UTC (1-2pm ET).
    schedule="0 18 * * *",
    start_date=datetime(2026, 12, 1),
    catchup=False,          # backfill is handled by the pipeline itself (LOAD_AUDIT), not by Airflow catchup
    max_active_runs=1,
    default_args=default_args,
    tags=["cfpb", "snowflake", "dbt", "mds"],
    doc_md=__doc__,
) as dag:

    create_tables = PythonOperator(
        task_id="create_tables",
        python_callable=_create_tables,
    )

    extract_load = PythonOperator(
        task_id="extract_load_cfpb",
        python_callable=_extract_load,
        execution_timeout=timedelta(hours=2),   # first backfill (~7M rows) takes ~40 min
    )

    dbt_seed = BashOperator(
        task_id="dbt_seed",
        bash_command=DBT_CMD.format(command="seed"),
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=DBT_CMD.format(command="run"),
        execution_timeout=timedelta(hours=1),
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=DBT_CMD.format(command="test"),
        execution_timeout=timedelta(hours=1),
    )

    verify = PythonOperator(
        task_id="verify_snowflake",
        python_callable=_verify,
    )

    create_tables >> extract_load >> dbt_seed >> dbt_run >> dbt_test >> verify
