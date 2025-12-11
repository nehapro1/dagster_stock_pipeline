from dagster import job, op, In, Nothing
from ops.fetch_and_store import fetch_and_store

@job
def fetch_stock_job():
    fetch_and_store()
