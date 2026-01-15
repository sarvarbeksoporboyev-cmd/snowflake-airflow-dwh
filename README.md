# Snowflake + Airflow mini DWH (3-layer pipeline)

This repo contains a **mini data warehouse** (≈ 8–10 tables) built on **Snowflake** and an **Airflow** orchestration layer.

It is designed to satisfy the task requirements:

- 3 layers: **Stage 1 (LANDING/RAW)** → **Stage 2 (STAGING)** → **Stage 3 (DWH)**
- Load data via Airflow (multiple ways)
- Procedures + streams used for incremental processing
- Audit logging of inserted/updated rows
- Time Travel examples (2 DDL + 2 DML)
- Secure View + Row Level Security policy on a fact table
- (Optional) BI connection instructions

> Dataset: `Airline Dataset.csv` (place the full file into `./data/Airline Dataset.csv`).
> A small sample is included as `./data/airline_dataset_sample.csv`.

---

## 1) High-level architecture

**Snowflake objects**

- **LANDING**:
  - Internal stage: `LANDING.AIRLINE_INT_STAGE`
  - Table: `LANDING.RAW_AIRLINE_BOOKINGS` (1:1 with source CSV)
  - Stream: `LANDING.RAW_AIRLINE_BOOKINGS_STREAM`

- **STAGING**:
  - Table: `STAGING.STG_AIRLINE_BOOKINGS` (typed + cleaned)
  - Stream: `STAGING.STG_AIRLINE_BOOKINGS_STREAM`

- **DWH**:
  - Dimensions:
    - `DWH.DIM_PASSENGER`
    - `DWH.DIM_AIRPORT`
    - `DWH.DIM_PILOT`
    - `DWH.DIM_DATE`
  - Fact:
    - `DWH.FACT_AIRLINE_BOOKINGS`

- **UTIL**:
  - `UTIL.AUDIT_ETL_LOG`

- **SECURITY**:
  - Row access policy: `SECURITY.RAP_DEPARTURE_COUNTRY`
  - Secure view: `DWH.VW_FACT_AIRLINE_BOOKINGS_SECURE`

**Airflow DAGs**

- `dag_00_put_and_copy_raw.py`
  - Method A: `PUT` file → internal stage
  - Then `CALL LANDING.SP_COPY_RAW_AIRLINE_BOOKINGS(run_id)` (1:1 load)

- `dag_01_copy_raw_direct.py`
  - Method B: `COPY INTO` executed directly from Airflow (no procedure)

- `dag_10_main_pipeline.py`
  - `CALL STAGING.SP_MERGE_STG_AIRLINE_BOOKINGS(run_id)` (uses stream)
  - `CALL DWH.SP_MERGE_DWH_AIRLINE_BOOKINGS(run_id)` (uses stream)

---

## 2) Snowflake setup (run once)

1. Create a free Snowflake trial account.
2. In Snowflake Worksheets, run the SQL scripts:

- `snowflake/sql/00_bootstrap.sql`
- `snowflake/sql/01_tables_and_streams.sql`
- `snowflake/sql/02_procedures.sql`
- `snowflake/sql/03_security.sql`

Time Travel examples are in: `snowflake/sql/04_time_travel_examples.sql`

---

## 3) Airflow setup (local Docker)

### 3.1 Start Airflow

```bash
docker compose up -d
```

Open Airflow UI: http://localhost:8080  
Login: `admin / admin`

### 3.2 Configure Snowflake connection in Airflow

Create an Airflow Connection:

- **Conn Id**: `snowflake_airline`
- **Conn Type**: `Snowflake`
- **Login**: your Snowflake user
- **Password**: your Snowflake password
- **Extra** (JSON), example:

```json
{
  "account": "YOUR_ACCOUNT_LOCATOR.region.cloud",
  "warehouse": "COMPUTE_WH",
  "database": "AIRLINE_DWH",
  "role": "SYSADMIN"
}
```

### 3.3 Put the dataset in the data folder

Place the full dataset in:

```
./data/Airline Dataset.csv
```

It will be mounted into the container at:

```
/opt/airflow/data/Airline Dataset.csv
```

---

## 4) Run the pipeline

1. Trigger **dag_00_put_and_copy_raw** (loads into Stage 1 / LANDING)
2. Trigger **dag_10_main_pipeline** (Stage 1 → Stage 2 → Stage 3)

Optional: run **dag_01_copy_raw_direct** to demonstrate a second loading method.

---

## 5) Audit logging

All ETL steps write to:

- `UTIL.AUDIT_ETL_LOG`

Each procedure records:

- step name
- target table
- query id
- inserted/updated/deleted row counts
- status + error (if any)

---

## 6) Row Level Security + Secure View

- A **row access policy** is attached to the fact table:
  - `SECURITY.RAP_DEPARTURE_COUNTRY` on `DWH.FACT_AIRLINE_BOOKINGS(DEPARTURE_COUNTRY_CODE)`

- A **secure view** is created for consumption:
  - `DWH.VW_FACT_AIRLINE_BOOKINGS_SECURE`

---

## 7) Optional BI report

Connect any BI tool (Power BI/Tableau/Looker Studio/Superset) to Snowflake and use the secure view:

- `DWH.VW_FACT_AIRLINE_BOOKINGS_SECURE`

A simple report idea:
- Bookings count by `DEPARTURE_COUNTRY_CODE`, `FLIGHT_STATUS`, `DEPARTURE_DATE`

---

## 8) How to publish to a public Git repo

I cannot publish repositories for you from this environment, but this folder is ready to push.

```bash
git init
git add .
git commit -m "Snowflake Airflow DWH task"
git branch -M main
git remote add origin https://github.com/<your-username>/snowflake-airflow-dwh.git
git push -u origin main
```

✅ After pushing, paste your public repository URL as the submission link.
