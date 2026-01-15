from __future__ import annotations

import os
from datetime import datetime

from airflow import DAG
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator

SNOWFLAKE_CONN_ID = "snowflake_airline"

CSV_PATH = os.environ.get("AIRLINE_CSV_PATH", "/opt/airflow/data/Airline Dataset.csv")
STAGE_FQN = "@AIRLINE_DWH.LANDING.AIRLINE_INT_STAGE"

# Method B (load): execute COPY INTO directly from Airflow (no procedure)
COPY_SQL = f"""
COPY INTO AIRLINE_DWH.LANDING.RAW_AIRLINE_BOOKINGS
  (SRC_ROW_NUMBER, PASSENGER_ID, FIRST_NAME, LAST_NAME, GENDER, AGE, NATIONALITY,
   AIRPORT_NAME, AIRPORT_COUNTRY_CODE, COUNTRY_NAME, AIRPORT_CONTINENT, CONTINENTS,
   DEPARTURE_DATE, ARRIVAL_AIRPORT_CODE, PILOT_NAME, FLIGHT_STATUS, TICKET_TYPE, PASSENGER_STATUS,
   SRC_FILE_NAME)
FROM (
  SELECT
    $1, $2, $3, $4, $5, $6, $7,
    $8, $9, $10, $11, $12,
    $13, $14, $15, $16, $17, $18,
    METADATA$FILENAME
  FROM {STAGE_FQN}
)
FILE_FORMAT = (FORMAT_NAME = 'AIRLINE_DWH.LANDING.FF_AIRLINE_CSV')
FORCE = TRUE
ON_ERROR = 'ABORT_STATEMENT';
"""

with DAG(
    dag_id="dag_01_copy_raw_direct",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=["snowflake", "landing", "load"],
) as dag:
    put_file = SnowflakeOperator(
        task_id="put_file_to_internal_stage",
        snowflake_conn_id=SNOWFLAKE_CONN_ID,
        sql=f"""PUT 'file://{CSV_PATH}' {STAGE_FQN}
                 AUTO_COMPRESS=TRUE
                 OVERWRITE=TRUE
              """,
    )

    copy_raw_direct = SnowflakeOperator(
        task_id="copy_raw_direct_sql",
        snowflake_conn_id=SNOWFLAKE_CONN_ID,
        sql=COPY_SQL,
    )

    put_file >> copy_raw_direct
