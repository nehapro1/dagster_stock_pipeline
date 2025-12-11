import os
import requests
import json
from dagster import op, get_dagster_logger
from utils.db import get_db_conn
from datetime import datetime

API_URL = "https://www.alphavantage.co/query"

@op(config_schema={"symbols": list}, required_resource_keys=set())
def fetch_and_store(context=None):
    logger = get_dagster_logger()
    cfg = {}
    # if run config provided, use it; otherwise fallback to env or default
    if context and context.op_config:
        cfg = context.op_config
    symbols = cfg.get("symbols") or os.environ.get("DEFAULT_SYMBOLS", "AAPL,MSFT").split(",")
    api_key = os.environ.get("ALPHA_VANTAGE_API_KEY")
    db_url = os.environ.get("DATABASE_URL")
    if not api_key:
        logger.error("ALPHA_VANTAGE_API_KEY not set in environment")
        raise Exception("Missing API key")
    if not db_url:
        logger.error("DATABASE_URL not set in environment")
        raise Exception("Missing DATABASE_URL")

    for symbol in symbols:
        symbol = symbol.strip().upper()
        params = {
            "function": "TIME_SERIES_DAILY_ADJUSTED",
            "symbol": symbol,
            "outputsize": "compact",
            "apikey": api_key
        }
        try:
            logger.info(f"Fetching data for {symbol}")
            resp = requests.get(API_URL, params=params, timeout=30)
            resp.raise_for_status()
            payload = resp.json()
        except requests.RequestException as e:
            logger.error(f"Network/API error fetching {symbol}: {e}")
            continue
        # handle API error messages or missing keys gracefully
        if "Error Message" in payload:
            logger.error(f"API returned error for {symbol}: {payload.get('Error Message')}")
            continue
        if "Note" in payload:
            logger.warning(f"API notice: {payload.get('Note')} -- possible rate limit. Stopping further requests this run.")
            break
        time_series = payload.get("Time Series (Daily)")
        if not time_series:
            logger.error(f"No 'Time Series (Daily)' in payload for {symbol}; storing raw payload for inspection")
            raw = json.dumps(payload)
            _upsert(db_url, symbol, raw, logger)
            continue
        # Convert the most recent date entry to JSON and insert
        try:
            latest_date = max(time_series.keys())
            latest_data = time_series[latest_date]
            record = {
                "date": latest_date,
                "meta": payload.get("Meta Data", {}),
                "timeseries_point": latest_data
            }
            _upsert(db_url, symbol, json.dumps(record), logger)
        except Exception as e:
            logger.exception(f"Error parsing/storing data for {symbol}: {e}")
            continue

def _upsert(db_url, symbol, json_text, logger):
    # Using psycopg2 via SQLAlchemy URL (psycopg2 is required in the Docker image)
    import psycopg2
    from urllib.parse import urlparse
    try:
        # Expect DATABASE_URL like: postgresql+psycopg2://user:pass@host:5432/dbname
        # psycopg2 needs a libpq style: postgres://user:pass@host:5432/dbname (remove the dialect+driver prefix)
        conn_str = db_url.replace("postgresql+psycopg2://", "postgresql://")
        logger.info(f"Connecting to DB to upsert for {symbol}")
        conn = psycopg2.connect(conn_str)
        cur = conn.cursor()
        insert_sql = """
    INSERT INTO stock_daily (symbol, fetched_at, data)
    VALUES (%s, now() AT TIME ZONE 'utc', %s::jsonb)
    ON CONFLICT (symbol, fetched_at) DO NOTHING;
"""

        cur.execute(insert_sql, (symbol, json_text))
        conn.commit()
        cur.close()
        conn.close()
        logger.info(f"Stored data for {symbol}")
    except Exception as e:
        logger.exception(f"DB error storing data for {symbol}: {e}")
