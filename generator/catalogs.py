"""Sinh 3 bang danh muc: dia ban, dan toc, quoc tich.

Danh muc dia ban = fixture co dinh (moi dong phuc vu mot ca kiem thu, xem docs/Basic_and_Detail_Design.md, Buoc 2)
+ xa sinh them cho du so luong. Ma xa la gia lap.
"""
from datetime import datetime

DBHC_COLUMNS = ["ID", "MA_DBHC", "MA_CHA", "TEN", "TINH_TRANG", "STATUS",
                "MA_DBHC_SN", "IS_CAP_XA", "NGAY_HIEU_LUC", "NGAY_HET_HIEU_LUC"]

HL_2025 = datetime(2025, 7, 1)

# (MA_DBHC, TEN, MA_DBHC_SN)
TINH_FIXTURE = [
    ("01TTT", "Thành phố Hà Nội", "01"),
    ("33TTT", "Tỉnh Hưng Yên", "33;34"),
    ("38TTT", "Tỉnh Thanh Hóa", "38"),
    ("79TTT", "Thành phố Hồ Chí Minh", "79;74;77"),
    ("97TTT", "Bộ Quốc phòng", "97"),
    ("98TTT", "Bộ Công an", "98"),
]

# (MA_DBHC, MA_CHA, TEN, MA_DBHC_SN)
XA_FIXTURE = [
    ("00004", "01TTT", "Phường giả lập 00004", "00013;00004;00019"),  # De muc 2.4: xa gop
    ("00007", "01TTT", "Phường giả lập 00007", "00025;00028"),  # De Phan 2 muc 2: 00028 mo ho, cung tinh
    ("00010", "01TTT", "Phường giả lập 00010", "00028;00031"),
    ("12457", "33TTT", "Xã giả lập 12457", "12457;12460"),  # De muc 2.4: vi du 12457
    ("12466", "33TTT", "Xã giả lập 12466", "12466;12470"),  # De Phan 2 muc 2: 12470 mo ho, khac tinh
    ("26740", "79TTT", "Phường giả lập 26740", "26740;12470"),
    ("14800", "38TTT", "Phường giả lập 14800", "14800"),
]

# De Phan 2 muc 2: phai co "View loc danh muc dang hieu luc" -> can dong het hieu luc
INACTIVE = [
    ("34TTT", None, "Tỉnh Thái Bình (cũ)", "34"),
    ("00013", "01TTT", "Phường giả lập 00013 (cũ)", "00013"),
]

# Dai ma de sinh them xa cho tung tinh (buoc 3 de tranh trung fixture)
FILLER_START = {"01TTT": 100, "33TTT": 12500, "38TTT": 14900, "79TTT": 26800}


def build_dbhc(xa_per_tinh):
    rows, next_id = [], 1

    def add(ma, cha, ten, sn, active=True):
        nonlocal next_id
        rows.append((next_id, ma, cha, ten,
                     "1" if active else "0", "1" if active else "0", sn,
                     1 if cha else 0, datetime(2020, 1, 1) if not active else HL_2025,
                     None if active else HL_2025))
        next_id += 1

    for ma, ten, sn in TINH_FIXTURE:
        add(ma, None, ten, sn)
    for ma, cha, ten, sn in XA_FIXTURE:
        add(ma, cha, ten, sn)
    for tinh, start in FILLER_START.items():
        for i in range(xa_per_tinh):
            code = f"{start + 3 * i:05d}"
            add(code, tinh, f"Xã giả lập {code}", code)
    for ma, cha, ten, sn in INACTIVE:
        add(ma, cha, ten, sn, active=False)
    return rows


def address_lookups(dbhc_rows):
    """Tu danh muc, dung cac bang tra cuu ma anomalies.py can."""
    active = [r for r in dbhc_rows if r[4] == "1"]
    xa_rows = [r for r in active if r[2] is not None]
    tinh_rows = [r for r in active if r[2] is None]

    current_xa = [(r[2], r[1]) for r in xa_rows]           # (tinh, xa)
    owners = {}                                             # ma cu -> [(xa_moi, tinh)]
    for r in xa_rows:
        for old in r[6].split(";"):
            if old != r[1]:
                owners.setdefault(old, []).append((r[1], r[2]))
    old_xa = [(old, lst[0][0], lst[0][1]) for old, lst in owners.items() if len(lst) == 1]
    ambiguous_xa = {old: [t for _, t in lst] for old, lst in owners.items() if len(lst) > 1}

    old_tinh = {}                                           # tinh moi -> [ma cu NNTTT]
    for r in tinh_rows:
        olds = [c for c in r[6].split(";") if c != r[1][:2]]
        if olds:
            old_tinh[r[1]] = [f"{c}TTT" for c in olds]

    return {
        "current_xa": current_xa,
        "old_xa": old_xa,                                   # [(ma_cu, xa_moi, tinh)]
        "ambiguous_xa": ambiguous_xa,                       # {ma_cu: [tinh...]}
        "old_tinh": old_tinh,                               # {'33TTT': ['34TTT'], ...}
        "tinh_codes": sorted({t for t, _ in current_xa}),
    }


DANTOC_COLUMNS = ["ID", "CAN_CU", "MA", "NGAY_HL", "NGAY_HET_HL", "TEN"]
CAN_CU = "QĐ 121-TCTK/PPCĐ ngày 02/03/1979 (giả lập)"


def build_dan_toc():
    old, new = datetime(1979, 3, 2), datetime(2020, 1, 1)
    end_old = datetime(2019, 12, 31)
    rows = [
        (1, CAN_CU, "01", old, end_old, "Kinh"),   # phien ban cu
        (11, CAN_CU, "01", new, None, "Kinh"),     # phien ban moi, cung MA
        (2, CAN_CU, "02", old, end_old, "Tày"),
        (12, CAN_CU, "02", new, None, "Tày"),
        (3, CAN_CU, "03", old, None, "Thái"),
        (4, CAN_CU, "04", old, None, "Hoa"),
        (5, CAN_CU, "05", old, None, "Khơ-me"),
        (6, CAN_CU, "06", old, None, "Mường"),
        (7, CAN_CU, "07", old, None, "Nùng"),
        (8, CAN_CU, "08", old, None, "Mông"),
    ]
    return rows


QUOC_TICH_COLUMNS = ["ID", "MA", "TEN"]


def build_quoc_tich():
    return [
        (233, "VN", "Việt Nam"), (116, "KH", "Campuchia"), (120, "LA", "Lào"),
        (45, "CN", "Trung Quốc"), (113, "JP", "Nhật Bản"), (118, "KR", "Hàn Quốc"),
        (228, "US", "Hoa Kỳ"), (81, "FR", "Pháp"), (220, "TH", "Thái Lan"),
        (192, "RU", "Nga"),
    ]