from dagster import repository
from jobs.fetch_stock_job import fetch_stock_job
from dagster import schedule

@repository
def repo():
    return [fetch_stock_job]

# Hourly schedule (runs at minute 5 every hour to avoid exact top-of-hour API bursts)
@schedule(cron_schedule="5 * * * *", job_name="fetch_stock_job", execution_timezone="UTC")
def hourly_fetch_schedule(context):
    return {"ops": {"fetch_and_store": {"config": {"symbols": ["AAPL","MSFT"]}}}}
