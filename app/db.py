"""Connection pool + a helper that gives you exactly one database transaction."""
from contextlib import contextmanager

from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

from app.config import DATABASE_URL, DB_POOL_MAX_SIZE

pool = ConnectionPool(
    conninfo=DATABASE_URL,
    min_size=1,
    max_size=DB_POOL_MAX_SIZE,
    kwargs={"row_factory": dict_row},  # rows come back as dicts: row["balance"]
    open=False,
)


def open_pool() -> None:
    pool.open(wait=True)


def close_pool() -> None:
    pool.close()


@contextmanager
def transaction():
    """Borrow a connection and run one transaction: COMMIT on success, ROLLBACK on any exception."""
    with pool.connection() as conn, conn.transaction():
        yield conn
