from __future__ import annotations

from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator
from airflow.sensors.external_task import ExternalTaskSensor

DEFAULT_ARGS = {
    "owner": "you",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

# NOTE:
# - The SQL below uses Snowflake's built-in time-series modeling:
#   CREATE SNOWFLAKE.ML.FORECAST ...  and  MODEL!FORECAST(...)
# - Depending on account/edition, the exact names of output columns can vary.
#   If your account shows a slightly different signature, tweak the SELECT list
#   (e.g., PREDICTION vs PREDICTED_VALUE, or TIMESTAMP vs DATE).

FORECAST_SQL = """
BEGIN
  -- Ensure forecast table exists
  CREATE TABLE IF NOT EXISTS FORECAST_STOCK_PRICES (
      SYMBOL STRING,
      DATE DATE,
      OPEN FLOAT,
      CLOSE FLOAT,
      MIN FLOAT,
      MAX FLOAT,
      VOLUME FLOAT
  );

  -- Train or refresh a multi-series forecast model (one model handles many SYMBOLs)
  CREATE OR REPLACE SNOWFLAKE.ML.FORECAST STOCK_FC_MODEL
    INPUT_DATA        => SYSTEM$QUERY_REFERENCE('
        SELECT SYMBOL, DATE, CLOSE
        FROM RAW_STOCK_PRICES
    '),
    SERIES_COLNAME    => 'SYMBOL',
    TIMESTAMP_COLNAME => 'DATE',
    TARGET_COLNAME    => 'CLOSE';

  -- Generate a 7-day horizon forecast per symbol
  CREATE OR REPLACE TEMP TABLE PRED AS
  SELECT
      SYMBOL,
      CAST(FORECAST_TIMESTAMP AS DATE) AS DATE,
      NULL::FLOAT AS OPEN,
      FORECAST_VALUE AS CLOSE,          -- If your account returns a different name, adjust here
      NULL::FLOAT AS MIN,
      NULL::FLOAT AS MAX,
      NULL::FLOAT AS VOLUME
  FROM TABLE(STOCK_FC_MODEL!FORECAST(
      HORIZON => 7
  ));

  -- Upsert into the persistent forecast table
  MERGE INTO FORECAST_STOCK_PRICES tgt
  USING PRED src
    ON tgt.SYMBOL = src.SYMBOL AND tgt.DATE = src.DATE
  WHEN MATCHED THEN UPDATE SET
      CLOSE = src.CLOSE
  WHEN NOT MATCHED THEN INSERT (SYMBOL, DATE, OPEN, CLOSE, MIN, MAX, VOLUME)
      VALUES (src.SYMBOL, src.DATE, src.OPEN, src.CLOSE, src.MIN, src.MAX, src.VOLUME);

  -- Keep the union view fresh
  CREATE OR REPLACE VIEW FINAL_STOCK_PRICES AS
  SELECT * FROM RAW_STOCK_PRICES
  UNION ALL
  SELECT * FROM FORECAST_STOCK_PRICES;
END;
"""

with DAG(
    dag_id="ml_forecast",
    description="Use Snowflake built-in ML FORECAST to predict next 7 days into FORECAST_STOCK_PRICES",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2025,10,1),
    schedule_interval="@daily",
    catchup=False,
    tags=["forecast","snowflake","built-in-ml"],
) as dag:

    wait_for_ingest = ExternalTaskSensor(
        task_id="wait_for_ingest",
        external_dag_id="yfinance_to_snowflake",
        external_task_id="ingest_yfinance_to_snowflake",
        execution_delta=timedelta(0),
        poke_interval=60,
        timeout=60*60,
        mode="reschedule",
    )

    run_forecast = SnowflakeOperator(
        task_id="run_snowflake_ml_forecast",
        sql=FORECAST_SQL,
        snowflake_conn_id="snowflake_default",
    )

    wait_for_ingest >> run_forecast
