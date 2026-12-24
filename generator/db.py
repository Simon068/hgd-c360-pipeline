"""Kết nối Oracle và ghi dữ liệu theo lô.

Đọc thông tin kết nối từ docker/.env (cùng file với docker compose).
Chạy thử kết nối:  python -m generator.db
"""
import os
from pathlib import Path

import oracledb
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[1]
load_dotenv(ROOT / "docker" / ".env")

_PREFIX = {"src": "SRC", "dst": "DST"}


def connect(role="src"):
    """Mở kết nối. role='src' -> user VSS, role='dst' -> user DHUB."""
    prefix = _PREFIX[role]
    return oracledb.connect(
        user=os.environ[f"{prefix}_USER"],
        password=os.environ[f"{prefix}_PASSWORD"],
        dsn=os.environ["ORACLE_DSN"],
    )


def truncate(conn, tables):
    """Xóa sạch dữ liệu các bảng (dùng khi chạy lại seed)."""
    with conn.cursor() as cur:
        for table in tables:
            cur.execute(f"TRUNCATE TABLE {table}")


def insert_rows(conn, table, columns, rows, batch=5000, types=None):
    """Ghi danh sách tuple vào bảng theo lô, commit mỗi lô.

    rows: list các tuple, thứ tự giá trị đúng thứ tự columns.
    types: (tùy chọn) list kiểu bind theo thứ tự columns, vd oracledb.DB_TYPE_NUMBER,
           None = để oracledb tự đoán. Cần khi dòng đầu tiên có cột số/ngày = NULL.
    Trả về số dòng đã ghi.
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
