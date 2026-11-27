from importlib.resources import files

from .db import connect


def migrate(dsn: str) -> list[str]:
    with connect(dsn) as conn:
        conn.execute("CREATE SCHEMA IF NOT EXISTS catalog")
        conn.execute("CREATE TABLE IF NOT EXISTS catalog.schema_migrations (version text primary key, applied_at timestamptz default now())")
        done = {r[0] for r in conn.execute("SELECT version FROM catalog.schema_migrations").fetchall()}
        applied = []
        for resource in sorted(files("thesis_ingest").joinpath("migrations").iterdir(), key=lambda x: x.name):
            if resource.name.endswith(".sql") and resource.name not in done:
                with conn.transaction(): conn.execute(resource.read_text())
                conn.execute("INSERT INTO catalog.schema_migrations(version) VALUES (%s)", (resource.name,)); applied.append(resource.name)
        return applied
