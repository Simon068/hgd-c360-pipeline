"""Pool ket noi Oracle (python-oracledb thin mode, khong can Oracle Client).

Dung API dong bo (khong dung ban async): ban async cua driver loi tren vong lap su kien
cua Windows (TypeError: Expected bytes, got bytearray, gap 22/12). FastAPI chay ham `def`
trong nhom luong rieng nen van phuc vu nhieu yeu cau cung luc; pool gioi han so ket noi
Oracle, yeu cau thu POOL_MAX + 1 cho den khi co ket noi ranh.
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
    """Chay SELECT, tra ve list dict {TEN_COT: gia_tri}."""
    with _pool.acquire() as conn, conn.cursor() as cur:
        cur.execute(sql, params)
        cols = [d[0] for d in cur.description]
        return [dict(zip(cols, r)) for r in cur.fetchall()]


def ghi_lo(sql, rows):
    """INSERT nhieu dong trong 1 lan goi (executemany), COMMIT 1 lan."""
    with _pool.acquire() as conn:
        with conn.cursor() as cur:
            cur.executemany(sql, rows)
        conn.commit()
