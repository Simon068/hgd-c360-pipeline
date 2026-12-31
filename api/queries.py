"""Câu SQL của 4 API. Bảng: DHUB.C360_THONG_TIN_CA_NHAN (sql/c360/06), index: sql/api/01."""

BANG = "DHUB.C360_THONG_TIN_CA_NHAN"

# Tên trường trả về: 2 mã đặt theo tên của Đề (MA_SO_BHXH = MA_CD, MA_SO_BHXH_CU = MA_CD_OLD),
# các trường còn lại giữ tên cột C360.
COT = """MA_CD AS MA_SO_BHXH, MA_CD_OLD AS MA_SO_BHXH_CU, SO_DINH_DANH, HO_TEN, HO_TEN_KHONG_DAU,
       NGAY_SINH, NGAY_SINH_GOC, GIOI_TINH, IS_ALIVE, SO_CMTND_GOC, SO_DIEN_THOAI,
       MA_DAN_TOC, TEN_DAN_TOC, MA_QUOC_TICH, TEN_QUOC_TICH,
       MA_TINH, MA_XA, MA_TINH_GOC, MA_XA_GOC, MA_TINH_LH, MA_XA_LH, MA_TINH_LH_GOC, MA_XA_LH_GOC,
       MA_TINH_KS, MA_XA_KS, MA_TINH_KS_GOC, MA_XA_KS_GOC, MA_HO_GD, ID, DQ_FLAGS, SYNC_DATE"""

# 1 = C360 đang nạp lại, hoặc lần nạp trước hỏng giữa chừng (sql/c360/09): bảng đang trống
SQL_TAM_DUNG = "SELECT TAM_DUNG FROM DHUB.C360_SYNC_CONTROL WHERE ID = 1"

# ---------- API 1 / API 2: dò mã qua 3 tầng ----------
TANG = {1: "MA_SO_BHXH", 2: "MA_SO_BHXH_CU", 3: "SO_DINH_DANH"}

# Số bind trong IN (...) làm tròn lên 1 / 10 / 100 / 1000 (thêm mã cuối cho đủ): chỉ có 4 câu SQL
# khác nhau, Oracle dùng lại execution plan thay vì phân tích lại mỗi khi số mã thay đổi.
# 1000 cũng là giới hạn phần tử của IN (...) trong Oracle (ORA-01795), trùng giới hạn lô của Đề.
CO_BIND = (1, 10, 100, 1000)


def sql_do_ma(n):
    """3 tầng trong 1 lần gọi DB, mỗi nhánh đi 1 index; cột TANG cho biết dòng khớp ở tầng nào,
    KHOA = giá trị đã khớp (chính là mã người gọi gửi lên)."""
    binds = ", ".join(f":m{i}" for i in range(n))
    return f"""
SELECT 1 AS TANG, MA_CD AS KHOA, {COT} FROM {BANG} WHERE MA_CD IN ({binds})
UNION ALL
SELECT 2, MA_CD_OLD, {COT} FROM {BANG} WHERE MA_CD_OLD IN ({binds})
UNION ALL
SELECT 3, SO_DINH_DANH, {COT} FROM {BANG} WHERE SO_DINH_DANH IN ({binds})"""


# ---------- API 3: họ tên + ngày sinh ----------
# Bỏ dấu họ tên nhập vào: giống hệt biểu thức HO_TEN_KHONG_DAU của sql/c360/05_v_chuan_hoa.sql,
# thêm bước cắt khoảng trắng thừa (view 05 làm ở bước 1). Viết bằng SQL, không viết lại bằng Python,
# để 2 bên không lệch nhau.
KHONG_DAU = r"""UPPER(TO_CHAR(TRANSLATE(DECOMPOSE(TRANSLATE(
           TRIM(REGEXP_REPLACE(:ho_ten, '[[:space:]]+', ' ')), UNISTR('\0111\0110'), 'dD')),
           'a' || UNISTR('\0300\0301\0303\0309\0323\0302\0306\031B'), 'a')))"""

SQL_TIM_KIEM = f"""
SELECT {COT} FROM {BANG}
WHERE  HO_TEN_KHONG_DAU = {KHONG_DAU}
  -- khớp khi 1 bên là phần đầu của bên kia:
  --   nhập 19950815 -> khớp DB '19950815', '199508' (rút gọn) và '1995' (rút gọn)
  --   nhập 1995     -> khớp mọi ngày sinh bắt đầu bằng 1995
  AND  (NGAY_SINH IN (SUBSTR(:ngay_sinh, 1, 4), SUBSTR(:ngay_sinh, 1, 6), :ngay_sinh)
        OR NGAY_SINH LIKE :ngay_sinh || '%')
ORDER  BY MA_CD
FETCH  FIRST :so_dong ROWS ONLY"""


# ---------- API 4: bản ghi thay đổi, phân trang theo con trỏ (SYNC_DATE, ID) ----------
# THAO_TAC = 'U': người mới hoặc vừa đổi, đủ trường; 'D': người không còn trên C360, chỉ có mã, ID, SYNC_DATE.
COT_XOA = ("MA_CD AS MA_SO_BHXH, "
           + ", ".join(f"NULL AS {c.split()[-1]}" for c in " ".join(COT.split()).split(", ")[1:-3])
           + ", ID, NULL AS DQ_FLAGS, SYNC_DATE")

# Dòng đứng sau con trỏ, chia 3 khoảng để mỗi khoảng đi thẳng tới chỗ cần đọc trong index. Viết gộp
# "SYNC_DATE >= :sd AND (... OR ...)" thì mỗi trang đọc lại index từ đầu ngày giờ đó, mà Full Load ghi cùng
# 1 SYNC_DATE cho cả bảng: trang càng về sau càng chậm.
SAU_CON_TRO = ("AND SYNC_DATE = :sd AND NVL(ID, '-') = :id AND MA_CD > :ma",
               "AND SYNC_DATE = :sd AND NVL(ID, '-') > :id",
               "AND SYNC_DATE > :sd")


def sql_thay_doi(co_con_tro):
    """Trang đầu: không có con trỏ. Trang sau: lấy dòng đứng sau dòng cuối của trang trước.
    Cần cả ID: Full Load ghi cùng 1 SYNC_DATE cho cả bảng, chỉ SYNC_DATE thì không phân trang được.
    MA_CD chỉ dùng khi ID trống hoặc trùng.

    Độ trễ an toàn: bỏ qua lô vừa ghi, có thể chưa COMMIT xong. Lô chạy lâu hơn độ trễ cũng không bị bỏ sót:
    mọi lô đều khóa Sync Control nên COMMIT lần lượt, dòng của lô sau luôn đứng sau con trỏ đã trả."""
    phan = []
    for thao_tac, bang, cot in (("U", BANG, COT), ("D", "DHUB.C360_DA_XOA", COT_XOA)):
        for dieu_kien in SAU_CON_TRO if co_con_tro else ("",):
            phan.append(f"""
SELECT * FROM (
    SELECT '{thao_tac}' AS THAO_TAC, {cot} FROM {bang}
    WHERE  SYNC_DATE <= SYSDATE - :do_tre / 86400 {dieu_kien}
    ORDER  BY SYNC_DATE, NVL(ID, '-'), MA_CD)
WHERE ROWNUM <= :so_dong""")
    return ("SELECT * FROM (" + "\nUNION ALL".join(phan) + """)
ORDER  BY SYNC_DATE, NVL(ID, '-'), MA_SO_BHXH
FETCH  FIRST :so_dong ROWS ONLY""")


# ---------- Xác thực và audit ----------
SQL_KEY = "SELECT TEN, SCOPES FROM DHUB.API_KEY WHERE KEY_HASH = :ma_bam AND TRANG_THAI = 1"

SQL_AUDIT = """INSERT INTO DHUB.API_AUDIT_LOG
    (THOI_GIAN, KEY_TEN, API, THAM_SO, MA_HTTP, SO_KET_QUA, THOI_GIAN_MS)
VALUES (:1, :2, :3, :4, :5, :6, :7)"""
