import json
import logging
from threading import Lock
from typing import Any

from psycopg2.extensions import connection as PgConnection
from psycopg2.pool import ThreadedConnectionPool

from shared import config

_pool: ThreadedConnectionPool | None = None
_pool_lock = Lock()
_table_lock = Lock()
_table_ready = False


def _get_pool() -> ThreadedConnectionPool:
    global _pool
    with _pool_lock:
        if _pool is None:
            _pool = ThreadedConnectionPool(
                1,
                8,
                host=config.POSTGRES_HOST,
                port=config.POSTGRES_PORT,
                dbname=config.POSTGRES_DB,
                user=config.POSTGRES_USER,
                password=config.POSTGRES_PASSWORD,
            )
        return _pool


def _ensure_table(conn: PgConnection) -> None:
    global _table_ready
    if _table_ready:
        return
    with _table_lock:
        if _table_ready:
            return
        with conn.cursor() as cur:
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS notification_lifecycle_logs (
                    log_id BIGSERIAL PRIMARY KEY,
                    tracking_id VARCHAR(128) NOT NULL,
                    service_name VARCHAR(128) NOT NULL,
                    event_name VARCHAR(128) NOT NULL,
                    details JSONB NOT NULL DEFAULT '{}',
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                )
                """
            )
            cur.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_notification_lifecycle_tracking_time
                ON notification_lifecycle_logs (tracking_id, created_at, log_id)
                """
            )
        conn.commit()
        _table_ready = True


def ensure_lifecycle_log_table() -> None:
    pool = _get_pool()
    conn = pool.getconn()
    try:
        _ensure_table(conn)
    except Exception:
        conn.rollback()
        pool.putconn(conn, close=True)
        raise
    pool.putconn(conn)


def _persist_lifecycle_log(
    service_name: str,
    event: str,
    tracking_id: str,
    fields: dict[str, Any],
) -> None:
    pool = _get_pool()
    conn = pool.getconn()
    try:
        _ensure_table(conn)
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO notification_lifecycle_logs
                    (tracking_id, service_name, event_name, details)
                VALUES (%s, %s, %s, %s::jsonb)
                """,
                (tracking_id or "unknown", service_name, event, json.dumps(fields, default=str)),
            )
        conn.commit()
    except Exception:
        conn.rollback()
        pool.putconn(conn, close=True)
        raise
    pool.putconn(conn)


def log_lifecycle(
    logger: logging.Logger,
    event: str,
    tracking_id: str,
    level: int = logging.INFO,
    **fields: Any,
) -> None:
    details = " ".join(
        f"{key}={value!r}" for key, value in fields.items() if value is not None
    )
    message = "lifecycle event=%s tracking_id=%s"
    args: tuple[Any, ...] = (event, tracking_id or "unknown")
    if details:
        message += " %s"
        args += (details,)
    logger.log(level, message, *args)
    try:
        _persist_lifecycle_log(logger.name, event, tracking_id or "unknown", fields)
    except Exception:
        logger.exception(
            "lifecycle persistence_failed tracking_id=%s event=%s",
            tracking_id or "unknown",
            event,
        )
