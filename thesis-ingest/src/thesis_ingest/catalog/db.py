import psycopg


def connect(dsn: str):
    if not dsn: raise ValueError("CATALOG_DSN is required")
    return psycopg.connect(dsn, autocommit=True, connect_timeout=10)
