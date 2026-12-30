"""Tham số và tỷ lệ dữ liệu bẩn cho Script 1.

Xem docs/Basic_and_Detail_Design.md, Bước 2. Đổi tỷ lệ ở đây, không sửa trong code xử lý.
"""

# --- Tham số mặc định (seed.py cho phép ghi đè qua dòng lệnh) ---
DEFAULT_PERSONS = 1000
DEFAULT_SEED = 42
DEFAULT_BATCH = 5000
# Script 1 sinh và ghi từng khúc chừng này công dân rồi bỏ khỏi RAM: 100.000 người chiếm khoảng 200 MB,
# giữ cả 8 triệu người trong RAM thì cần khoảng 16 GB.
SEED_CHUNK = 100000

# Thư mục chứa 3 file CSV danh mục thật (DM_DBHC_*.csv, DM_DAN_TOC_*.csv, DM_QUOC_TICH_*.csv),
# tính từ thư mục đang chạy (gốc repo)
DANH_MUC_DIR = "."
# Giả định: tỷ lệ người dân tộc Kinh (Đề không cho số liệu); các dân tộc còn lại chia đều phần còn lại
DAN_TOC_KINH_RATE = 0.85

# Thứ tự TRUNCATE khi chạy lại (bảng chính trước, danh mục sau)
SOURCE_TABLES = [
    "VSS.VSS_HO_GD_NHANKHAU",
    "VSS.VSS_DM_DANTOC",
    "VSS.VSS_DM_QUOC_TICH",
    "VSS.VSS_DM_DBHC",
]

# --- Trạng thái nghiệp vụ ---
# Đề mục 2.1, Phần 1 mục 3: nhiều người chung 1 hộ để kiểm tra khóa (MA_CD, MA_HO_GD).
# Giả định: 1-6 người/hộ (trung bình 3,5), Đề không cho số liệu.
HO_SIZE_RANGE = (1, 6)
DUP_PERSON_RATE = 0.05          # Đề Phần 1 mục 1: 5% người có 2-3 dòng, MODIFY_DATE khác nhau
DUP_NEWEST_INVALID_RATE = 0.01  # Đề Phần 2 mục 1: dòng mới nhất bị lọc -> C360 phải lùi về dòng cũ
DUP_OLDER_DEGRADE_RATE = 0.5    # Đề Phần 3 mục 1: dòng hộ cũ hơn thiếu CCCD / chỉ có năm sinh
FILTER_ROW_RATE = 0.025         # Đề Phần 1 mục 1: 2-3% dòng bị lọc (TYPEID G* hoặc TRANG_THAI_DUYET 1/3/4)

# Đề mục 2.1: bản ghi bình thường có TYPEID NULL "hoặc mã tăng/thay đổi thông tin".
# Đề không cho tên mã -> giả định 2 mã (không bắt đầu bằng G).
TYPEID_VALID_CODES = ["TM", "TD"]
TYPEID_VALID_RATE = 0.10        # trong số dòng không bị lọc

# Suy ra từ Đề Phần 3 mục 3: API trả 409 khi 1 số định danh khớp >= 2 người khác nhau.
# Script 1 không liệt kê ca này; cài ở đây để C360/API có dữ liệu kiểm tra. Đặt 0 để tắt.
DUP_SO_DINH_DANH_RATE = 0.001   # tỷ lệ công dân bị gán CCCD của người khác

# --- Phân bổ dữ liệu bẩn: mỗi nhóm cộng lại phải bằng 1.0 ---
MA_TINH_DIST = {"nnttt": 0.85, "0nn": 0.04, "n_nn": 0.04, "empty": 0.04, "invalid": 0.03}
MA_TINH_OLD_CODE_RATE = 0.10    # trong nhóm nnttt / 0nn / n_nn: dùng mã tỉnh cũ (34, 74, 77)

MA_XA_DIST = {
    "current": 0.80, "old": 0.06, "lost_zero": 0.04,
    "ambiguous": 0.03, "tinh_mismatch": 0.03, "invalid": 0.04,
}
XA_LOST_ZERO_OLD_RATE = 0.30    # trong nhóm lost_zero: mã xã cũ mất số 0 ('00013' -> '13')

NGAY_SINH_DIST = {"full": 0.85, "year_only": 0.05, "year_month": 0.04, "invalid": 0.03, "null": 0.03}
BIRTH_YEAR_RANGE = (1930, 2025)
# Đề Phần 1 mục 1 chỉ có lỗi mốc dưới (17500101); Đề Phần 2 mục 3 cần cả "ngoài khoảng" mốc trên.
# Giả định: giá trị ngày sinh tương lai.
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
    """Báo lỗi sớm nếu một nhóm tỷ lệ không cộng lại bằng 1.0."""
    groups = {
        "MA_TINH_DIST": MA_TINH_DIST, "MA_XA_DIST": MA_XA_DIST,
        "NGAY_SINH_DIST": NGAY_SINH_DIST, "ID_DOC_DIST": ID_DOC_DIST,
        "PHONE_DIST": PHONE_DIST, "QUOC_TICH_DIST": QUOC_TICH_DIST,
    }
    for name, dist in groups.items():
        total = sum(dist.values())
        if abs(total - 1.0) > 1e-9:
            raise ValueError(f"{name} cong lai = {total}, phai bang 1.0")
