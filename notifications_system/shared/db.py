import json
import time
import logging
from contextlib import contextmanager
import psycopg2
from psycopg2.extras import RealDictCursor
from psycopg2.pool import ThreadedConnectionPool
import redis
import httpx

from shared import config

logger = logging.getLogger("shared.db")

_pg_pool = None
_redis_client = None


def init_pg_pool(minconn=2, maxconn=15):
    global _pg_pool
    if _pg_pool is not None:
        return _pg_pool
    for attempt in range(30):
        try:
            _pg_pool = ThreadedConnectionPool(
                minconn,
                maxconn,
                host=config.POSTGRES_HOST,
                port=config.POSTGRES_PORT,
                dbname=config.POSTGRES_DB,
                user=config.POSTGRES_USER,
                password=config.POSTGRES_PASSWORD,
                cursor_factory=RealDictCursor,
            )
            return _pg_pool
        except Exception as exc:
            logger.warning("Waiting for PostgreSQL (%s/30): %s", attempt + 1, exc)
            time.sleep(2)
    raise RuntimeError("Could not connect to PostgreSQL")


@contextmanager
def get_db_conn(commit=False):
    pool = init_pg_pool()
    conn = pool.getconn()
    try:
        yield conn
        if commit:
            conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        pool.putconn(conn)


def get_redis():
    global _redis_client
    if _redis_client is None:
        _redis_client = redis.Redis(
            host=config.REDIS_HOST,
            port=config.REDIS_PORT,
            decode_responses=True,
        )
    return _redis_client


def ch_query(sql: str, params: dict | None = None) -> list[dict]:
    url = f"http://{config.CLICKHOUSE_HOST}:{config.CLICKHOUSE_PORT}/"
    auth = (config.CLICKHOUSE_USER, config.CLICKHOUSE_PASSWORD) if config.CLICKHOUSE_PASSWORD else None
    full_sql = f"{sql.strip()} FORMAT JSON"
    resp = httpx.post(
        url,
        params={"database": config.CLICKHOUSE_DB, **(params or {})},
        content=full_sql.encode("utf-8"),
        auth=auth,
        timeout=10.0,
    )
    resp.raise_for_status()
    data = resp.json()
    return data.get("data", [])


def ch_insert_rows(table: str, rows: list[dict]):
    if not rows:
        return
    url = f"http://{config.CLICKHOUSE_HOST}:{config.CLICKHOUSE_PORT}/"
    auth = (config.CLICKHOUSE_USER, config.CLICKHOUSE_PASSWORD) if config.CLICKHOUSE_PASSWORD else None
    ndjson = "\n".join(json.dumps(r, default=str) for r in rows)
    query = f"INSERT INTO {config.CLICKHOUSE_DB}.{table} FORMAT JSONEachRow"
    resp = httpx.post(
        url,
        params={"query": query},
        content=ndjson.encode("utf-8"),
        auth=auth,
        timeout=10.0,
    )
    resp.raise_for_status()
