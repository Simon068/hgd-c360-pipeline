"""Async Batch Audit Log (Đề Phần 3 mục 3).

API chỉ bỏ bản ghi vào hàng đợi trong bộ nhớ rồi trả lời ngay (không chờ DB). 1 luồng nền
cứ 2 giây lấy hết hàng đợi, ghi xuống DHUB.API_AUDIT_LOG theo lô 500 dòng
(executemany, 1 lần COMMIT mỗi lô).
Oracle lỗi thì đưa lô đó lại hàng đợi, đợt sau ghi tiếp. Mất kết nối đúng lúc COMMIT thì không biết lô đã ghi
hay chưa, nên có thể ghi trùng: chấp nhận trùng hơn là mất.
Đổi lại: tiến trình API bị kill đột ngột thì mất các dòng chưa ghi (bình thường ~2 giây, lúc Oracle lỗi thì
mọi dòng đang chờ); hàng đợi đầy thì bỏ dòng mới.
Tắt bình thường (Ctrl+C, docker stop) thì ghi nốt phần còn lại trước khi dừng.
"""
import queue
import sys
import threading
from datetime import datetime, timedelta, timezone

import oracledb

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


def _tra_lai(lo):
    """Đưa lô chưa ghi được về cuối hàng đợi (mỗi dòng mang sẵn THOI_GIAN nên thứ tự không quan trọng).
    Không chờ: hết chỗ thì bỏ phần còn lại. Trả về số dòng bị bỏ."""
    for i, dong in enumerate(lo):
        try:
            _hang_doi.put_nowait(dong)
        except queue.Full:
            return len(lo) - i
    return 0


def _xa_hang_doi():
    """Ghi hết hàng đợi. Lỗi Oracle thì dừng, đợt sau thử lại."""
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
        except (oracledb.IntegrityError, oracledb.DataError) as e:      # dữ liệu sai: thử lại vẫn hỏng
            print(f"[audit] bo {len(lo)} dong, du lieu sai: {e}", file=sys.stderr)
        except (oracledb.Error, db.KhongPhanHoi) as e:
            bo = _tra_lai(lo)
            print(f"[audit] chua ghi duoc {len(lo)} dong, bo {bo}, dang cho {_hang_doi.qsize()}: {e}",
                  file=sys.stderr)
            return
        except Exception as e:      # lỗi khác không được làm chết luồng nền
            print(f"[audit] bo {len(lo)} dong: {e}", file=sys.stderr)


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
    if _hang_doi.qsize():
        print(f"[audit] mat {_hang_doi.qsize()} dong chua ghi", file=sys.stderr)
