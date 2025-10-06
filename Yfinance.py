from __future__ import annotations

from datetime import datetime, timedelta
import pandas as pd
import yfinance as yf

from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import PythonOperator
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook

DEFAULT_ARGS = {
    "owner": "you",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

def yf_to_dataframe(tickers: list[str], period: str = "180d") -> pd.DataFrame:
    frames = []
    for t in tickers:
        df = yf.download(t, period=period, interval="1d", auto_adjust=False, progress=False)
        if df is None or df.empty:
            continue
        df = df.reset_index().rename(columns={
            "Date":"date","Open":"open","Close":"close","Low":"low","High":"high","Volume":"volume"
        })
        df["symbol"] = t.upper()
        df["date"] = pd.to_datetime(df["date"]).dt.date
        frames.append(df[["symbol","date","open","close","low","high","volume"]])
    if not frames:
        return pd.DataFrame(columns=["symbol","date","open","close","low","high","volume"])
    out = pd.concat(frames, ignore_index=True).dropna()
    out = out.drop_duplicates(subset=["symbol","date"]).sort_values(["symbol","date"]).reset_index(drop=True)
    return out

def ingest_func(**context):
    tickers = [t.strip().upper() for t in Variable.get("TICKERS", default_var="NVDA,AAPL").split(",") if t.strip()]
    sf_db     = Variable.get("SNOWFLAKE_DATABASE", default_var=None)
    sf_schema = Variable.get("SNOWFLAKE_SCHEMA",   default_var=None)

    df = yf_to_dataframe(tickers, period="180d")
    if df.empty:
        raise ValueError("No price data fetched; check TICKERS / network")

    hook = SnowflakeHook(snowflake_conn_id="snowflake_default")
    conn = hook.get_conn()
    cur  = conn.cursor()

    if sf_db:     cur.execute(f"USE DATABASE {sf_db}")
    if sf_schema: cur.execute(f"USE SCHEMA {sf_schema}")
    cur.execute("SELECT CURRENT_DATABASE(), CURRENT_SCHEMA()")
    db, schema = cur.fetchone()

    # Ensure objects
    cur.execute(f"""
    CREATE TABLE IF NOT EXISTS {db}.{schema}.RAW_STOCK_PRICES (
        SYMBOL STRING, DATE DATE, OPEN FLOAT, CLOSE FLOAT, MIN FLOAT, MAX FLOAT, VOLUME FLOAT,
        CONSTRAINT PK_STOCK PRIMARY KEY (SYMBOL, DATE)
    );""")
    cur.execute(f"""
    CREATE TABLE IF NOT EXISTS {db}.{schema}.FORECAST_STOCK_PRICES (
        SYMBOL STRING, DATE DATE, OPEN FLOAT, CLOSE FLOAT, MIN FLOAT, MAX FLOAT, VOLUME FLOAT
    );""")
    cur.execute(f"""
    CREATE OR REPLACE VIEW {db}.{schema}.FINAL_STOCK_PRICES AS
    SELECT * FROM {db}.{schema}.RAW_STOCK_PRICES
    UNION ALL
    SELECT * FROM {db}.{schema}.FORECAST_STOCK_PRICES;""")

    # Upsert via temp table + MERGE
    load_df = df.copy()
    load_df["MIN"] = load_df["low"]; load_df["MAX"] = load_df["high"]
    load_df = load_df.rename(columns=str.upper)[["SYMBOL","DATE","OPEN","CLOSE","MIN","MAX","VOLUME"]]

    from datetime import datetime as dt
    from snowflake.connector.pandas_tools import write_pandas
    stage = f"RAW_STOCK_PRICES_STAGE_{int(dt.now().timestamp())}"
    cur.execute(f"CREATE TEMPORARY TABLE {db}.{schema}.{stage} LIKE {db}.{schema}.RAW_STOCK_PRICES;")
    write_pandas(conn, load_df, table_name=stage, database=db, schema=schema, quote_identifiers=False)

    cur.execute(f"""
    MERGE INTO {db}.{schema}.RAW_STOCK_PRICES tgt
    USING {db}.{schema}.{stage} src
      ON tgt.SYMBOL = src.SYMBOL AND tgt.DATE = src.DATE
    WHEN MATCHED THEN UPDATE SET OPEN=src.OPEN, CLOSE=src.CLOSE, MIN=src.MIN, MAX=src.MAX, VOLUME=src.VOLUME
    WHEN NOT MATCHED THEN INSERT (SYMBOL, DATE, OPEN, CLOSE, MIN, MAX, VOLUME)
      VALUES (src.SYMBOL, src.DATE, src.OPEN, src.CLOSE, src.MIN, src.MAX, src.VOLUME);
    """)

with DAG(
    dag_id="Y_finance",
    description="Fetch OHLCV via yfinance and load to Snowflake (RAW_STOCK_PRICES)",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2025,10,1),
    schedule_interval="@daily",
    catchup=False,
    tags=["yfinance","snowflake","ingest"],
) as dag:
    ingest = PythonOperator(
        task_id="ingest_yfinance_to_snowflake",
        python_callable=ingest_func,
        provide_context=True,
    )
