
```markdown
# AtmoSync — Mid-Project Review Setup

Everything needed to get Kafka → Snowflake → dbt → Superset running end-to-end.

## 0. Setup Python Environment (Windows)
You must use Python 3.12 for dbt to work.
```powershell
py -3.12 -m venv .venv312
.venv312\Scripts\activate
python -m pip install -r requirements.txt
```

## 1. Start Kafka (+ Kafka UI + Superset) locally
Requires Docker Desktop installed and running.
```powershell
docker compose up -d
```
- Kafka broker: `localhost:9092`
- Kafka UI: http://localhost:8080
- Superset: http://localhost:8088

*Note: The IoT simulator auto-creates the Kafka topic, so no manual `docker exec kafka-topics.sh` is needed.*

## 2. Set up Snowflake
1. Run `snowflake_setup.sql` in your Snowflake Snowsight worksheet.
2. Note your account identifier (e.g., `EAZLZDI-JA72391`), username, and password.

## 3. Run the simulator (producer)
In Terminal 1:
```powershell
.venv312\Scripts\activate
python iot_simulator.py
```

## 4. Run the Kafka → Snowflake consumer
In Terminal 2:
```powershell
.venv312\Scripts\activate
$env:SNOWFLAKE_ACCOUNT="EAZLZDI-JA72391"
$env:SNOWFLAKE_USER="HARDIK0324CHAUHAN"
$env:SNOWFLAKE_PASSWORD="YOUR_PASSWORD"
python kafka_to_snowflake.py
```
Sanity-check in Snowsight:
```sql
SELECT COUNT(*) FROM ATMOSYNC_DB.RAW.container_telemetry_raw;
```

## 5. Run dbt
In Terminal 3:
```powershell
.venv312\Scripts\activate
cd dbt_atmosync
dbt debug      # confirms the connection works
dbt run        # builds stg_container_telemetry as a view
```

## 6. Connect Superset to Snowflake
1. If this is a fresh Docker container, install the Snowflake driver and init the DB:
   ```powershell
   docker exec -it atmosync-superset pip install snowflake-sqlalchemy
   docker exec -it atmosync-superset superset fab create-admin --username admin --firstname Admin --lastname User --email admin@example.com --password admin
   docker exec -it atmosync-superset superset db upgrade
   docker exec -it atmosync-superset superset init
   docker restart atmosync-superset
   ```
2. In Superset (http://localhost:8088): **Settings → Database Connections → + Database → Other**
3. SQLAlchemy URI:
   ```text
   snowflake://HARDIK0324CHAUHAN:YOUR_PASSWORD@EAZLZDI-JA72391/ATMOSYNC_DB/STAGING?warehouse=ATMOSYNC_WH&role=ACCOUNTADMIN
   ```
4. Add a dataset pointing at `STAGING.stg_container_telemetry`.
5. Build a Line Chart: X-Axis = `event_timestamp`, Metrics = `AVG(temperature_c)`, Dimensions = `container_id`.
