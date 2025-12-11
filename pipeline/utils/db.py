import os
import psycopg2
from urllib.parse import urlparse

def get_db_conn():
    db_url = os.environ.get("DATABASE_URL")
    if not db_url:
        raise Exception("DATABASE_URL not set")
    conn_str = db_url.replace("postgresql+psycopg2://", "postgresql://")
    return psycopg2.connect(conn_str)
