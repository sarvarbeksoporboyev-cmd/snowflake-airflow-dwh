from __future__ import annotations

import os
from datetime import datetime

from airflow import DAG
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator

SNOWFLAKE_CONN_ID = "snowflake_airline"

CSV_PATH = os.environ.get("AIRLINE_CSV_PATH", "/opt/airflow/data/Airline Dataset.csv")
STAGE_FQN = "@AIRLINE_DWH.LANDING.AIRLINE_INT_STAGE"

with DAG(
    dag_id="dag_10_main_pipeline",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=["snowflake", "pipeline", "streams", "dwh"],
) as dag:
    # Load file into stage (PUT)
    put_file = SnowflakeOperator(
        task_id="put_file_to_internal_stage",
        snowflake_conn_id=SNOWFLAKE_CONN_ID,
        sql=f"""PUT 'file://{CSV_PATH}' {STAGE_FQN}
                 AUTO_COMPRESS=TRUE
                 OVERWRITE=TRUE
              """,
    )

    # Stage 1 (LANDING): Copy file(s) -> RAW (1:1)
    copy_raw = SnowflakeOperator(
        task_id="stage1_copy_raw_via_procedure",
        snowflake_conn_id=SNOWFLAKE_CONN_ID,
        sql="""CALL AIRLINE_DWH.LANDING.SP_COPY_RAW_AIRLINE_BOOKINGS('{{ run_id }}', '.*', TRUE);""",
    )

    # Stage 2 (STAGING): RAW stream -> STG
    merge_stg = SnowflakeOperator(
        task_id="stage2_merge_stg_from_raw_stream",
        snowflake_conn_id=SNOWFLAKE_CONN_ID,
        sql="""CALL AIRLINE_DWH.STAGING.SP_MERGE_STG_AIRLINE_BOOKINGS('{{ run_id }}');""",
    )

    # Stage 3 (DWH): STG stream -> dims + fact
    merge_dwh = SnowflakeOperator(
        task_id="stage3_merge_dwh_from_stg_stream",
        snowflake_conn_id=SNOWFLAKE_CONN_ID,
        sql="""CALL AIRLINE_DWH.DWH.SP_MERGE_DWH_AIRLINE_BOOKINGS('{{ run_id }}');""",
    )

    put_file >> copy_raw >> merge_stg >> merge_dwh
