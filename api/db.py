"""Pool kết nối Oracle (python-oracledb thin mode, không cần Oracle Client).

Dùng API đồng bộ (không dùng bản async): bản async của driver lỗi trên vòng lặp sự kiện
của Windows (TypeError: Expected bytes, got bytearray). FastAPI chạy hàm `def`
trong nhóm luồng riêng nên vẫn phục vụ nhiều yêu cầu cùng lúc; pool giới hạn số kết nối
Oracle, yêu cầu thứ POOL_MAX + 1 chờ đến khi có kết nối rảnh.
"""
import oracledb

from api import config

_pool = None


def mo():
    global _pool
    _pool = oracledb.create_pool(user=config.API_USER, password=config.API_PASSWORD,
                                 dsn=config.DSN, min=1, max=config.POOL_MAX, increment=1)


def dong():
    if _pool is not None:
        _pool.close(force=True)


def doc(sql, params):
    """Chạy SELECT, trả về list dict {TEN_COT: gia_tri}."""
    with _pool.acquire() as conn, conn.cursor() as cur:
        cur.execute(sql, params)
        cols = [d[0] for d in cur.description]
        return [dict(zip(cols, r)) for r in cur.fetchall()]


def ghi_lo(sql, rows):
    """INSERT nhiều dòng trong 1 lần gọi (executemany), COMMIT 1 lần."""
    with _pool.acquire() as conn:
        with conn.cursor() as cur:
            cur.executemany(sql, rows)
        conn.commit()
