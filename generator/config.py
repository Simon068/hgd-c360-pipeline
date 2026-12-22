"""Tham so va ty le du lieu ban cho Script 1.

Xem docs/Basic_and_Detail_Design.md, Buoc 2. Doi ty le o day, khong sua trong code xu ly.
"""

# --- Tham so mac dinh (seed.py cho phep ghi de qua dong lenh) ---
DEFAULT_PERSONS = 1000
DEFAULT_SEED = 42
DEFAULT_BATCH = 5000

# Thu muc chua 3 file CSV danh muc that (DM_DBHC_*.csv, DM_DAN_TOC_*.csv, DM_QUOC_TICH_*.csv),
# tinh tu thu muc dang chay (goc repo)
DANH_MUC_DIR = "."
# GIA DINH: ty le nguoi dan toc Kinh (De khong cho so lieu); cac dan toc con lai chia deu phan con lai
DAN_TOC_KINH_RATE = 0.85

# Thu tu TRUNCATE khi chay lai (bang chinh truoc, danh muc sau)
SOURCE_TABLES = [
    "VSS.VSS_HO_GD_NHANKHAU",
    "VSS.VSS_DM_DANTOC",
    "VSS.VSS_DM_QUOC_TICH",
    "VSS.VSS_DM_DBHC",
]

# --- Trang thai nghiep vu ---
# De muc 2.1, Phan 1 muc 3: nhieu nguoi chung 1 ho de kiem tra khoa (MA_CD, MA_HO_GD).
# GIA DINH: 1-6 nguoi/ho (trung binh 3,5), De khong cho so lieu.
HO_SIZE_RANGE = (1, 6)
DUP_PERSON_RATE = 0.05          # De Phan 1 muc 1: 5% nguoi co 2-3 dong, MODIFY_DATE khac nhau
DUP_NEWEST_INVALID_RATE = 0.01  # De Phan 2 muc 1: dong moi nhat bi loc -> C360 phai lui ve dong cu
DUP_OLDER_DEGRADE_RATE = 0.5    # De Phan 3 muc 1: dong ho cu hon thieu CCCD / chi co nam sinh
FILTER_ROW_RATE = 0.025         # De Phan 1 muc 1: 2-3% dong bi loc (TYPEID G* hoac TRANG_THAI_DUYET 1/3/4)

# De muc 2.1: ban ghi binh thuong co TYPEID NULL "hoac ma tang/thay doi thong tin".
# De khong cho ten ma -> GIA DINH 2 ma (khong bat dau bang G), hoi mentor ma that (QA).
TYPEID_VALID_CODES = ["TM", "TD"]
TYPEID_VALID_RATE = 0.10        # trong so dong khong bi loc

# SUY RA TU De Phan 3 muc 3: API tra 409 khi 1 so dinh danh khop >= 2 nguoi khac nhau.
# Script 1 khong liet ke ca nay; cai o day de C360/API co du lieu kiem tra (cho mentor xac nhan).
# Dat 0 de tat.
DUP_SO_DINH_DANH_RATE = 0.001   # ty le cong dan bi gan CCCD cua nguoi khac

# --- Phan bo du lieu ban: moi nhom cong lai phai bang 1.0 ---
MA_TINH_DIST = {"nnttt": 0.85, "0nn": 0.04, "n_nn": 0.04, "empty": 0.04, "invalid": 0.03}
MA_TINH_OLD_CODE_RATE = 0.10    # trong nhom nnttt / 0nn / n_nn: dung ma tinh cu (34, 74, 77)

MA_XA_DIST = {
    "current": 0.80, "old": 0.06, "lost_zero": 0.04,
    "ambiguous": 0.03, "tinh_mismatch": 0.03, "invalid": 0.04,
}
XA_LOST_ZERO_OLD_RATE = 0.30    # trong nhom lost_zero: ma xa cu mat so 0 ('00013' -> '13')

NGAY_SINH_DIST = {"full": 0.85, "year_only": 0.05, "year_month": 0.04, "invalid": 0.03, "null": 0.03}
BIRTH_YEAR_RANGE = (1930, 2025)
# De Phan 1 muc 1 chi co loi moc duoi (17500101); De Phan 2 muc 3 can ca "ngoai khoang" moc tren.
# GIA DINH: gia tri ngay sinh tuong lai.
NGAY_SINH_FUTURE = 20400101

ID_DOC_DIST = {"cccd12": 0.77, "cmnd9_only": 0.12, "null": 0.08, "cccd_in_cmnd": 0.03}

PHONE_DIST = {
    "standard": 0.75, "prefix_84": 0.05, "prefix_840": 0.05,
    "missing_zero": 0.05, "with_spaces": 0.05, "invalid": 0.05,
}

QUOC_TICH_DIST = {"vn_code": 0.85, "vn_id": 0.10, "invalid": 0.03, "other": 0.02}
DAN_TOC_INVALID_RATE = 0.03
NAME_EXTRA_SPACE_RATE = 0.05


def check_distributions():
    """Bao loi som neu mot nhom ty le khong cong lai bang 1.0."""
    groups = {
        "MA_TINH_DIST": MA_TINH_DIST, "MA_XA_DIST": MA_XA_DIST,
        "NGAY_SINH_DIST": NGAY_SINH_DIST, "ID_DOC_DIST": ID_DOC_DIST,
        "PHONE_DIST": PHONE_DIST, "QUOC_TICH_DIST": QUOC_TICH_DIST,
    }
    for name, dist in groups.items():
        total = sum(dist.values())
        if abs(total - 1.0) > 1e-9:
            raise ValueError(f"{name} cong lai = {total}, phai bang 1.0")
