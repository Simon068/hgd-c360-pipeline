"""3 bảng danh mục: đọc từ file CSV thật, thêm ca xã mơ hồ.

File CSV nằm ở config.DANH_MUC_DIR, tên dạng DM_DBHC_<thoi_gian>.csv, DM_DAN_TOC_<thoi_gian>.csv,
DM_QUOC_TICH_<thoi_gian>.csv (*.csv đã nằm trong .gitignore, không đẩy lên repo).

Danh mục địa bàn thật khác mô tả của Đề mục 2.4, làm theo dữ liệu thật:
  - không có cột STATUS -> ghi NULL
  - mã tỉnh 2 số ('01', không có đuôi TTT); MA_CHA của tỉnh = '0003' (dòng TW đã hết hiệu lực),
    không phải NULL -> nhận diện tỉnh bằng IS_CAP_XA = 0
  - cột DM_VUNG_ID không có trong bảng nguồn -> bỏ
Bảng nhân khẩu vẫn ghi mã tỉnh dạng 'NNTTT' như Đề Phần 1 mục 1 (xem nk_tinh).
"""
import csv
from datetime import datetime
from pathlib import Path

from generator import config

DBHC_COLUMNS = ["ID", "MA_DBHC", "MA_CHA", "TEN", "TINH_TRANG", "MA_DBHC_SN",
                "IS_LT", "IS_CAP_XA", "NGAY_HIEU_LUC", "NGAY_HET_HIEU_LUC"]
DBHC_NUMBER_COLS = {"ID", "IS_LT", "IS_CAP_XA"}
DBHC_DATE_COLS = {"NGAY_HIEU_LUC", "NGAY_HET_HIEU_LUC"}

# Danh mục thật không có mã xã cũ nào nằm trong MA_DBHC_SN của >= 2 xã mới, nhưng Đề Phần 1 mục 1
# yêu cầu cài ca này. Thêm ngoài dữ liệu thật: chép 1 mã xã cũ thật sang MA_DBHC_SN
# của thêm 1 xã mới. (mã xã cũ, xã mới nhận thêm mã đó)
MO_HO_THEM = [
    ("00006", "00025"),  # 00006 thuộc xã 00008 (Hà Nội) -> thêm vào 00025 (Hà Nội): mơ hồ cùng tỉnh
    ("11956", "25747"),  # 11956 thuộc xã 11953 (Hưng Yên) -> thêm vào 25747 (TP.HCM): mơ hồ khác tỉnh
]


# ---------- Đọc CSV ----------
def _find_csv(prefix):
    files = sorted(Path(config.DANH_MUC_DIR).glob(f"{prefix}_*.csv"))
    if len(files) != 1:
        raise FileNotFoundError(
            f"Can dung 1 file {prefix}_*.csv trong '{config.DANH_MUC_DIR}', tim thay {len(files)}")
    return files[0]


def _read_csv(prefix):
    with open(_find_csv(prefix), encoding="utf-8-sig", newline="") as f:
        return list(csv.DictReader(f))


def _num(s):
    return int(s) if s != "" else None


def _ts(s):                         # '2025-06-30 23:59:59.000'; ô rỗng -> NULL
    return datetime.strptime(s, "%Y-%m-%d %H:%M:%S.%f") if s else None


def _dbhc_value(col, s):
    if col in DBHC_NUMBER_COLS:
        return _num(s)
    if col in DBHC_DATE_COLS:
        return _ts(s)
    return s if s != "" else None


def dang_hieu_luc(r, now):
    """Cùng điều kiện với view V_C360_DM_DBHC_HL (sql/c360/01_dm_views.sql)."""
    return (r["TINH_TRANG"] == "1"
            and (r["NGAY_HIEU_LUC"] is None or r["NGAY_HIEU_LUC"] <= now)
            and (r["NGAY_HET_HIEU_LUC"] is None or r["NGAY_HET_HIEU_LUC"] > now))


def add_mo_ho(rows, now):
    """Áp MO_HO_THEM lên danh sách dòng (dict). Báo lỗi nếu CSV đổi khiến cặp mã không còn đúng."""
    xa = {r["MA_DBHC"]: r for r in rows if r["IS_CAP_XA"] == 1 and dang_hieu_luc(r, now)}
    for old, target in MO_HO_THEM:
        owners = [m for m, r in xa.items() if old in (r["MA_DBHC_SN"] or "").split(";") and m != old]
        if len(owners) != 1 or target not in xa or target in owners:
            raise ValueError(f"MO_HO_THEM ({old}, {target}) khong con hop voi CSV, chon lai cap ma")
        # xã đích có thể để trống MA_DBHC_SN (CSV có vài xã như vậy): khi đó chỉ ghi mã cũ,
        # không nối chuỗi để tránh ghi 'None;...' xuống nguồn
        sn = xa[target]["MA_DBHC_SN"]
        xa[target]["MA_DBHC_SN"] = f"{sn};{old}" if sn else old
    return rows


def load_dbhc(now):
    """Danh mục địa bàn từ CSV + ca mơ hồ. Trả về list tuple theo DBHC_COLUMNS."""
    rows = [{c: _dbhc_value(c, r[c]) for c in DBHC_COLUMNS} for r in _read_csv("DM_DBHC")]
    add_mo_ho(rows, now)
    return [tuple(r[c] for c in DBHC_COLUMNS) for r in rows]


# ---------- Bảng tra cứu cho anomalies.py / delta.py ----------
def nk_tinh(ma):
    """Mã tỉnh danh mục ('01') -> dạng ghi ở bảng nhân khẩu ('01TTT'), Đề Phần 1 mục 1."""
    return ma[:2] + "TTT"


def address_lookups(dbhc_rows, now):
    """Từ danh mục (list tuple theo DBHC_COLUMNS), dựng các bảng tra cứu mà anomalies.py cần.

    now: mốc so hiệu lực, nên là SYSDATE của DB (cùng mốc với view 01).
    """
    rows = [dict(zip(DBHC_COLUMNS, r)) for r in dbhc_rows]
    active = [r for r in rows if dang_hieu_luc(r, now)]
    tinh_rows = [r for r in active if r["IS_CAP_XA"] == 0]
    tinh_ma = {r["MA_DBHC"] for r in tinh_rows}
    xa_rows = [r for r in active if r["IS_CAP_XA"] == 1 and r["MA_CHA"] in tinh_ma]

    current_xa = [(nk_tinh(r["MA_CHA"]), r["MA_DBHC"]) for r in xa_rows]   # (tỉnh, xã)
    owners = {}                                             # mã cũ -> [(xa_moi, tinh)]
    for r in xa_rows:
        for old in (r["MA_DBHC_SN"] or "").split(";"):
            if old and old != r["MA_DBHC"]:
                owners.setdefault(old, []).append((r["MA_DBHC"], nk_tinh(r["MA_CHA"])))
    old_xa = [(old, lst[0][0], lst[0][1]) for old, lst in owners.items() if len(lst) == 1]
    ambiguous_xa = {old: [t for _, t in lst] for old, lst in owners.items() if len(lst) > 1}

    old_tinh = {}                                           # tỉnh mới -> [mã cũ NNTTT]
    for r in tinh_rows:
        olds = [c for c in (r["MA_DBHC_SN"] or "").split(";") if c and c != r["MA_DBHC"]]
        if olds:
            old_tinh[nk_tinh(r["MA_DBHC"])] = [nk_tinh(c) for c in olds]

    return {
        "current_xa": current_xa,
        "old_xa": old_xa,                                   # [(ma_cu, xa_moi, tinh)]
        "ambiguous_xa": ambiguous_xa,                       # {ma_cu: [tinh...]}
        "old_tinh": old_tinh,                               # {'33TTT': ['34TTT'], ...}
        "tinh_codes": sorted({t for t, _ in current_xa}),
        "now": now,                                         # SYSDATE: mốc trên của MODIFY_DATE, ngày sinh
    }


# ---------- Dân tộc, quốc tịch ----------
DANTOC_COLUMNS = ["ID", "CAN_CU", "MA", "NGAY_HL", "NGAY_HET_HL", "TEN"]
QUOC_TICH_COLUMNS = ["ID", "MA", "TEN"]


def load_dan_toc():
    return [(int(r["ID"]), r["CAN_CU"], r["MA"], _ts(r["NGAY_HL"]), _ts(r["NGAY_HET_HL"]), r["TEN"])
            for r in _read_csv("DM_DAN_TOC")]


def load_quoc_tich():
    return [(int(r["ID"]), r["MA"], r["TEN"]) for r in _read_csv("DM_QUOC_TICH")]


def dan_toc_lookup(dan_toc_rows):
    """Tỷ lệ gán DM_DAN_TOC_ID cho người mới: Kinh (MA '01') theo config, các ID còn lại chia đều.

    Lấy cả dòng đã hết hiệu lực: Đề mục 2.2 join theo ID, không xét hiệu lực.
    """
    ids = [r[0] for r in dan_toc_rows]
    kinh = [r[0] for r in dan_toc_rows if r[2] == "01"]
    others = len(ids) - len(kinh)
    weights = [config.DAN_TOC_KINH_RATE / len(kinh) if i in kinh
               else (1 - config.DAN_TOC_KINH_RATE) / others for i in ids]
    return {"dan_toc_ids": ids, "dan_toc_weights": weights}
