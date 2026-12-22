"""Cau SQL cua 4 API. Bang: DHUB.C360_THONG_TIN_CA_NHAN (sql/c360/06), index: sql/api/01."""

BANG = "DHUB.C360_THONG_TIN_CA_NHAN"

# Ten truong tra ve: 2 ma dat theo ten cua De (MA_SO_BHXH = MA_CD, MA_SO_BHXH_CU = MA_CD_OLD),
# cac truong con lai giu ten cot C360.
COT = """MA_CD AS MA_SO_BHXH, MA_CD_OLD AS MA_SO_BHXH_CU, SO_DINH_DANH, HO_TEN, HO_TEN_KHONG_DAU,
       NGAY_SINH, NGAY_SINH_GOC, GIOI_TINH, IS_ALIVE, SO_CMTND_GOC, SO_DIEN_THOAI,
       MA_DAN_TOC, TEN_DAN_TOC, MA_QUOC_TICH, TEN_QUOC_TICH,
       MA_TINH, MA_XA, MA_TINH_GOC, MA_XA_GOC, MA_TINH_LH, MA_XA_LH, MA_TINH_LH_GOC, MA_XA_LH_GOC,
       MA_TINH_KS, MA_XA_KS, MA_TINH_KS_GOC, MA_XA_KS_GOC, MA_HO_GD, ID, DQ_FLAGS, SYNC_DATE"""

# ---------- API 1 / API 2: do ma qua 3 tang ----------
TANG = {1: "MA_SO_BHXH", 2: "MA_SO_BHXH_CU", 3: "SO_DINH_DANH"}

# So bind trong IN (...) lam tron len 1 / 10 / 100 / 1000 (them ma cuoi cho du): chi co 4 cau SQL
# khac nhau, Oracle dung lai execution plan thay vi phan tich lai moi khi so ma thay doi.
# 1000 cung la gioi han phan tu cua IN (...) trong Oracle (ORA-01795), trung gioi han lo cua De.
CO_BIND = (1, 10, 100, 1000)


def sql_do_ma(n):
    """3 tang trong 1 lan goi DB, moi nhanh di 1 index; cot TANG cho biet dong khop o tang nao,
    KHOA = gia tri da khop (chinh la ma nguoi goi gui len)."""
    binds = ", ".join(f":m{i}" for i in range(n))
    return f"""
SELECT 1 AS TANG, MA_CD AS KHOA, {COT} FROM {BANG} WHERE MA_CD IN ({binds})
UNION ALL
SELECT 2, MA_CD_OLD, {COT} FROM {BANG} WHERE MA_CD_OLD IN ({binds})
UNION ALL
SELECT 3, SO_DINH_DANH, {COT} FROM {BANG} WHERE SO_DINH_DANH IN ({binds})"""


# ---------- API 3: ho ten + ngay sinh ----------
# Bo dau ho ten nhap vao: GIONG HET bieu thuc HO_TEN_KHONG_DAU cua sql/c360/05_v_chuan_hoa.sql,
# them buoc cat khoang trang thua (view 05 lam o buoc 1). Viet bang SQL, khong viet lai bang Python,
# de 2 ben khong lech nhau. Da kiem 22/12: ap len HO_TEN cua C360 khop 100% cot HO_TEN_KHONG_DAU.
KHONG_DAU = r"""UPPER(TO_CHAR(TRANSLATE(DECOMPOSE(TRANSLATE(
           TRIM(REGEXP_REPLACE(:ho_ten, '[[:space:]]+', ' ')), UNISTR('\0111\0110'), 'dD')),
           'a' || UNISTR('\0300\0301\0303\0309\0323\0302\0306\031B'), 'a')))"""

SQL_TIM_KIEM = f"""
SELECT {COT} FROM {BANG}
WHERE  HO_TEN_KHONG_DAU = {KHONG_DAU}
  -- khop khi 1 ben la phan dau cua ben kia:
  --   nhap 19950815 -> khop DB '19950815', '199508' (rut gon) va '1995' (rut gon)
  --   nhap 1995     -> khop moi ngay sinh bat dau bang 1995
  AND  (NGAY_SINH IN (SUBSTR(:ngay_sinh, 1, 4), SUBSTR(:ngay_sinh, 1, 6), :ngay_sinh)
        OR NGAY_SINH LIKE :ngay_sinh || '%')
ORDER  BY MA_CD
FETCH  FIRST :so_dong ROWS ONLY"""


# ---------- API 4: ban ghi thay doi, phan trang theo con tro (SYNC_DATE, ID) ----------
def sql_thay_doi(co_con_tro):
    """Trang dau: khong co con tro. Trang sau: lay dong dung SAU cap (SYNC_DATE, ID) cua trang truoc.
    Can ca ID: Full Load ghi cung 1 SYNC_DATE cho ca bang, chi SYNC_DATE thi khong phan trang duoc."""
    sau_con_tro = ("AND SYNC_DATE >= :sd AND (SYNC_DATE > :sd OR ID > :id)"
                   if co_con_tro else "")
    return f"""
SELECT {COT} FROM {BANG}
-- do tre an toan: bo qua lo Near Real-time vua ghi, co the chua COMMIT xong
WHERE  SYNC_DATE <= SYSDATE - :do_tre / 86400
       {sau_con_tro}
ORDER  BY SYNC_DATE, ID
FETCH  FIRST :so_dong ROWS ONLY"""


# ---------- Xac thuc va audit ----------
SQL_KEY = "SELECT TEN, SCOPES FROM DHUB.API_KEY WHERE KEY_HASH = :ma_bam AND TRANG_THAI = 1"

SQL_AUDIT = """INSERT INTO DHUB.API_AUDIT_LOG
    (THOI_GIAN, KEY_TEN, API, THAM_SO, MA_HTTP, SO_KET_QUA, THOI_GIAN_MS)
VALUES (:1, :2, :3, :4, :5, :6, :7)"""
