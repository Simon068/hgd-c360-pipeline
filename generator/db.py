"""Ket noi Oracle va ghi du lieu theo lo.

Doc thong tin ket noi tu docker/.env (cung file voi docker compose).
Chay thu ket noi:  python -m generator.db
"""
import os
from pathlib import Path

import oracledb
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[1]
load_dotenv(ROOT / "docker" / ".env")

_PREFIX = {"src": "SRC", "dst": "DST"}


def connect(role="src"):
    """Mo ket noi. role='src' -> user VSS, role='dst' -> user DHUB."""
    prefix = _PREFIX[role]
    return oracledb.connect(
        user=os.environ[f"{prefix}_USER"],
        password=os.environ[f"{prefix}_PASSWORD"],
        dsn=os.environ["ORACLE_DSN"],
    )


def truncate(conn, tables):
    """Xoa sach du lieu cac bang (dung khi chay lai seed)."""
    with conn.cursor() as cur:
        for table in tables:
            cur.execute(f"TRUNCATE TABLE {table}")


def insert_rows(conn, table, columns, rows, batch=5000, types=None):
    """Ghi danh sach tuple vao bang theo lo, commit moi lo.

    rows: list cac tuple, thu tu gia tri dung thu tu columns.
    types: (tuy chon) list kieu bind theo thu tu columns, vd oracledb.DB_TYPE_NUMBER,
           None = de oracledb tu doan. Can khi dong dau tien co cot so/ngay = NULL.
    Tra ve so dong da ghi.
    """
    col_list = ", ".join(columns)
    binds = ", ".join(f":{i + 1}" for i in range(len(columns)))
    sql = f"INSERT INTO {table} ({col_list}) VALUES ({binds})"

    written = 0
    with conn.cursor() as cur:
        for start in range(0, len(rows), batch):
            chunk = rows[start:start + batch]
            if types:
                cur.setinputsizes(*types)
            cur.executemany(sql, chunk)
            conn.commit()
            written += len(chunk)
    return written


def count_rows(conn, table):
    with conn.cursor() as cur:
        cur.execute(f"SELECT COUNT(*) FROM {table}")
        return cur.fetchone()[0]


if __name__ == "__main__":
    with connect("src") as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT USER, SYS_CONTEXT('USERENV', 'CON_NAME') FROM dual")
            user, container = cur.fetchone()
    print(f"Ket noi OK: user={user}, container={container}")
