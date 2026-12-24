"""Async Batch Audit Log (Đề Phần 3 mục 3).

API chỉ bỏ bản ghi vào hàng đợi trong bộ nhớ rồi trả lời ngay (không chờ DB). 1 luồng nền
cứ 2 giây lấy hết hàng đợi, ghi xuống DHUB.API_AUDIT_LOG theo lô 500 dòng
(executemany, 1 lần COMMIT mỗi lô).
Đổi lại: tiến trình API bị kill đột ngột thì mất các dòng chưa kịp ghi (tối đa ~2 giây).
Tắt bình thường (Ctrl+C, docker stop) thì ghi nốt phần còn lại trước khi dừng.
"""
import queue
import sys
import threading
from datetime import datetime, timedelta, timezone

from api import db, queries

GIO_VN = timezone(timedelta(hours=7))   # Việt Nam không có giờ mùa hè: UTC+7 cố định
CHU_KY_GIAY = 2.0
CO_LO = 500
# Hàng đợi đầy (DB chậm / mất kết nối) thì bỏ dòng mới, không để audit làm API chậm theo
TOI_DA_HANG_DOI = 50_000

_hang_doi = queue.Queue(maxsize=TOI_DA_HANG_DOI)
_dung = threading.Event()
_luong = None


def bay_gio():
    """Giờ Việt Nam, không múi giờ (cột TIMESTAMP, cùng quy ước giờ với container Oracle)."""
    return datetime.now(GIO_VN).replace(tzinfo=None)


def ghi(dong):
    """Thêm 1 dòng (THOI_GIAN, KEY_TEN, API, THAM_SO, MA_HTTP, SO_KET_QUA, THOI_GIAN_MS). Không chờ."""
    try:
        _hang_doi.put_nowait(dong)
    except queue.Full:
        pass            # hàng đợi đầy (DB lỗi lâu): bỏ dòng, không để API phải chờ


def _xa_hang_doi():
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
        except Exception as e:      # lỗi DB không được làm chết luồng nền
            print(f"[audit] khong ghi duoc {len(lo)} dong: {e}", file=sys.stderr)


def _chay():
    # wait() trả về True khi có lệnh dừng -> thoát vòng lặp; hết 2 giây -> ghi 1 đợt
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
    _xa_hang_doi()
