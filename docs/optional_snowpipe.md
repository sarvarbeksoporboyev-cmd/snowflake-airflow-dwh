# Optional: Snowpipe auto-ingest (external stage)

This is **optional** per the task statement. The working solution in this repo uses:
- Airflow `PUT` → internal stage → `COPY INTO` RAW

If you want to demonstrate Snowpipe (auto-ingest), you typically need:
- External stage (S3 / Azure / GCS)
- Event notification (SQS / Event Grid / PubSub)
- A Snowpipe definition that listens for new files

High-level Snowflake steps (AWS example):

1) Create an external stage
```sql
CREATE OR REPLACE STAGE LANDING.AIRLINE_EXT_STAGE
  URL='s3://<your-bucket>/<prefix>/'
  STORAGE_INTEGRATION=<your_storage_integration>
  FILE_FORMAT = LANDING.FF_AIRLINE_CSV;
```

2) Create a pipe
```sql
CREATE OR REPLACE PIPE LANDING.PIPE_RAW_AIRLINE_BOOKINGS
  AUTO_INGEST = TRUE
AS
COPY INTO LANDING.RAW_AIRLINE_BOOKINGS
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
  FROM @LANDING.AIRLINE_EXT_STAGE
)
ON_ERROR = 'ABORT_STATEMENT';
```

3) Configure the bucket notification to the pipe's notification channel
- Use `DESC PIPE LANDING.PIPE_RAW_AIRLINE_BOOKINGS;`
- Snowflake returns a notification channel ARN to plug into the bucket event configuration

4) (Optional) Airflow trigger
- Airflow can upload a file to the bucket and then poll pipe status:
```sql
SELECT SYSTEM$PIPE_STATUS('LANDING.PIPE_RAW_AIRLINE_BOOKINGS');
```

Snowpipe details differ by cloud provider; follow Snowflake docs for your platform.
