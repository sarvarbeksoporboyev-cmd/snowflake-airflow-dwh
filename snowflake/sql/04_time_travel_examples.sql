-- ============================================================
-- 04_time_travel_examples.sql
-- 2 DDL + 2 DML examples using Snowflake Time Travel
-- ============================================================

USE DATABASE AIRLINE_DWH;

-- ------------------------------------------------------------
-- DDL #1 (Time Travel): DROP + UNDROP
-- ------------------------------------------------------------
-- DROP TABLE DWH.DIM_PILOT;
-- UNDROP TABLE DWH.DIM_PILOT;

-- ------------------------------------------------------------
-- DDL #2 (Time Travel): CLONE a table at a past time (offset)
-- ------------------------------------------------------------
-- Creates a new table based on a historical version of the fact table.
-- (Run shortly after you load data, within the retention window.)
-- CREATE OR REPLACE TABLE DWH.FACT_AIRLINE_BOOKINGS_CLONE
--   CLONE DWH.FACT_AIRLINE_BOOKINGS AT (OFFSET => -60 * 5);

-- ------------------------------------------------------------
-- DML #1 (Time Travel): Query previous data using AT (OFFSET)
-- ------------------------------------------------------------
-- SELECT COUNT(*) AS cnt_5_minutes_ago
-- FROM DWH.FACT_AIRLINE_BOOKINGS AT (OFFSET => -60 * 5);

-- ------------------------------------------------------------
-- DML #2 (Time Travel): Query the table before a specific statement
-- ------------------------------------------------------------
-- Example workflow:
-- 1) Run an UPDATE and capture the query id (shown in the UI)
-- UPDATE DWH.FACT_AIRLINE_BOOKINGS
--   SET FLIGHT_STATUS = 'Delayed'
-- WHERE BOOKING_ID = '<some_booking_id>';

-- 2) Use BEFORE (STATEMENT => '<query_id>') to see the old values
-- SELECT *
-- FROM DWH.FACT_AIRLINE_BOOKINGS BEFORE (STATEMENT => '<update_query_id>')
-- WHERE BOOKING_ID = '<some_booking_id>';
