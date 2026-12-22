"""Async Batch Audit Log (De Phan 3 muc 3).

API chi bo ban ghi vao hang doi trong bo nho roi tra loi ngay (khong cho DB). 1 luong nen
cu 2 giay lay het hang doi, ghi xuong DHUB.API_AUDIT_LOG theo lo 500 dong
(executemany, 1 lan COMMIT moi lo).
Doi lai: tien trinh API bi kill dot ngot thi mat cac dong chua kip ghi (toi da ~2 giay).
Tat binh thuong (Ctrl+C, docker stop) thi ghi not phan con lai truoc khi dung.
"""
import queue
import sys
import threading
from datetime import datetime, timedelta, timezone

from api import db, queries

GIO_VN = timezone(timedelta(hours=7))   # Viet Nam khong co gio mua he: UTC+7 co dinh
CHU_KY_GIAY = 2.0
CO_LO = 500
# Hang doi day (DB cham / mat ket noi) thi bo dong moi, khong de audit lam API cham theo
TOI_DA_HANG_DOI = 50_000

_hang_doi = queue.Queue(maxsize=TOI_DA_HANG_DOI)
_dung = threading.Event()
_luong = None
so_dong_bo = 0          # so dong khong ghi duoc (hang doi day hoac DB loi)


def bay_gio():
    """Gio Viet Nam, khong mui gio (cot TIMESTAMP, cung quy uoc gio voi container Oracle)."""
    return datetime.now(GIO_VN).replace(tzinfo=None)


def ghi(dong):
    """Them 1 dong (THOI_GIAN, KEY_TEN, API, THAM_SO, MA_HTTP, SO_KET_QUA, THOI_GIAN_MS). Khong cho."""
    global so_dong_bo
    try:
        _hang_doi.put_nowait(dong)
    except queue.Full:
        so_dong_bo += 1


def _xa_hang_doi():
    global so_dong_bo
    while True:
        lo = []
        try:
            while len(lo) < CO_LO:
                lo.append(_hang_doi.get_nowait())
        except queue.Empty:
            pass
        if not lo:
            return
        try:
            db.ghi_lo(queries.SQL_AUDIT, lo)
        except Exception as e:      # loi DB khong duoc lam chet luong nen
            so_dong_bo += len(lo)
            print(f"[audit] khong ghi duoc {len(lo)} dong: {e}", file=sys.stderr)


def _chay():
    # wait() tra ve True khi co lenh dung -> thoat vong lap; het 2 giay -> ghi 1 dot
    while not _dung.wait(CHU_KY_GIAY):
        _xa_hang_doi()


def bat_dau():
    global _luong
    _dung.clear()
    _luong = threading.Thread(target=_chay, name="audit", daemon=True)
    _luong.start()


def dung():
    _dung.set()
    _luong.join()
    _xa_hang_doi()              # ghi not phan con lai
