-- init_db.sql: create a simple table to store stock time series data (daily snapshot)
CREATE TABLE IF NOT EXISTS stock_daily (
    symbol TEXT NOT NULL,
    fetched_at TIMESTAMP WITHOUT TIME ZONE DEFAULT (now() AT TIME ZONE 'utc'),
    data JSONB,
    PRIMARY KEY (symbol, fetched_at)
);
