"""Pool kết nối Oracle (python-oracledb thin mode, không cần Oracle Client).

Dùng API đồng bộ (không dùng bản async): bản async của driver lỗi trên vòng lặp sự kiện
của Windows (TypeError: Expected bytes, got bytearray). FastAPI chạy hàm `def`
trong nhóm luồng riêng nên vẫn phục vụ nhiều yêu cầu cùng lúc; pool giới hạn số kết nối
Oracle, yêu cầu thứ POOL_MAX + 1 chờ kết nối rảnh, tối đa CHO_KET_NOI_GIAY.
"""
from contextlib import contextmanager

import oracledb

from api import config

_pool = None


def mo():
    global _pool
    _pool = oracledb.create_pool(user=config.API_USER, password=config.API_PASSWORD,
                                 dsn=config.DSN, min=1, max=config.POOL_MAX, increment=1,
                                 getmode=oracledb.POOL_GETMODE_TIMEDWAIT,
                                 wait_timeout=config.CHO_KET_NOI_GIAY * 1000,
                                 tcp_connect_timeout=config.CHO_KET_NOI_GIAY)


def dong():
    if _pool is not None:
        _pool.close(force=True)


class KhongPhanHoi(Exception):
    """Oracle treo, mất kết nối hoặc hết kết nối rảnh (thử lại sau thì được), khác với lỗi câu SQL."""


@contextmanager
def _ket_noi():
    try:
        with _pool.acquire() as conn:
            conn.call_timeout = config.CHO_ORACLE_GIAY * 1000
            yield conn
    except oracledb.Error as e:
        # DPY-4005: hết hạn chờ pool; DPY-4024: quá call_timeout; DPY-4011: kết nối bị đóng
        if (isinstance(e, oracledb.OperationalError)
                or e.args[0].full_code in ("DPY-4005", "DPY-4024", "DPY-4011")):
            raise KhongPhanHoi(str(e)) from e
        raise
    except OSError as e:        # container Oracle đang tắt: không phân giải được tên máy, driver ném lỗi mạng
        raise KhongPhanHoi(str(e)) from e


def doc(sql, params):
    """Chạy SELECT, trả về list dict {TEN_COT: gia_tri}."""
    with _ket_noi() as conn, conn.cursor() as cur:
        cur.execute(sql, params)
        cols = [d[0] for d in cur.description]
        return [dict(zip(cols, r)) for r in cur.fetchall()]


def ghi_lo(sql, rows):
    """INSERT nhiều dòng trong 1 lần gọi (executemany), COMMIT 1 lần."""
    with _ket_noi() as conn:
        with conn.cursor() as cur:
            cur.executemany(sql, rows)
        conn.commit()
