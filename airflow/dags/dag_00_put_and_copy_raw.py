from __future__ import annotations

import os
from datetime import datetime

from airflow import DAG
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator

SNOWFLAKE_CONN_ID = "snowflake_airline"

CSV_PATH = os.environ.get("AIRLINE_CSV_PATH", "/opt/airflow/data/Airline Dataset.csv")
STAGE_FQN = "@AIRLINE_DWH.LANDING.AIRLINE_INT_STAGE"

with DAG(
    dag_id="dag_00_put_and_copy_raw",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=["snowflake", "landing", "load"],
) as dag:
    # Method A (load): PUT local file into Snowflake internal stage
    put_file = SnowflakeOperator(
        task_id="put_file_to_internal_stage",
        snowflake_conn_id=SNOWFLAKE_CONN_ID,
        sql=f"""PUT 'file://{CSV_PATH}' {STAGE_FQN}
                 AUTO_COMPRESS=TRUE
                 OVERWRITE=TRUE
              """,
    )

    # 1:1 load into Stage 1 (LANDING/RAW) via stored procedure
    copy_raw = SnowflakeOperator(
        task_id="copy_raw_via_procedure",
        snowflake_conn_id=SNOWFLAKE_CONN_ID,
        sql="""CALL AIRLINE_DWH.LANDING.SP_COPY_RAW_AIRLINE_BOOKINGS('{{ run_id }}', '.*', TRUE);""",
    )

    put_file >> copy_raw
