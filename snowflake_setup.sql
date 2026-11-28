-- AtmoSync - Snowflake setup
-- Run these statements once (e.g. via Snowsight web UI, or snowsql CLI)

CREATE WAREHOUSE IF NOT EXISTS ATMOSYNC_WH
    WAREHOUSE_SIZE = 'XSMALL'
    AUTO_SUSPEND = 60
    AUTO_RESUME = TRUE;

CREATE DATABASE IF NOT EXISTS ATMOSYNC_DB;

CREATE SCHEMA IF NOT EXISTS ATMOSYNC_DB.RAW;
CREATE SCHEMA IF NOT EXISTS ATMOSYNC_DB.STAGING;
CREATE SCHEMA IF NOT EXISTS ATMOSYNC_DB.MARTS;

USE WAREHOUSE ATMOSYNC_WH;
USE DATABASE ATMOSYNC_DB;
USE SCHEMA RAW;

CREATE TABLE IF NOT EXISTS container_telemetry_raw (
    event_id        STRING,
    container_id    STRING,
    cargo_type      STRING,
    temperature_c   FLOAT,
    humidity_pct    FLOAT,
    vibration_g     FLOAT,
    event_timestamp TIMESTAMP_NTZ,
    loaded_at       TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- Optional: mock commodity pricing table, used later for the
-- Spoilage Arbitrage calc (Week 3) -- distance-to-market / pricing side.
CREATE TABLE IF NOT EXISTS commodity_pricing_raw (
    cargo_type      STRING,
    market_name     STRING,
    price_per_kg    FLOAT,
    distance_km     FLOAT,
    as_of_date      DATE
);

-- Quick sanity check once the consumer has been running for a bit:
-- SELECT COUNT(*), MAX(loaded_at) FROM container_telemetry_raw;
