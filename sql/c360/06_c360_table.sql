-- Bang dich chuan hoa C360: MOI CONG DAN (MA_CD) DUNG 1 DONG (De P2, L275).
-- Chay 1 lan bang user DHUB:
--   docker exec -i oracle sqlplus dhub/<DST_PASSWORD>@//localhost:1521/FREEPDB1 @/opt/sql/c360/06_c360_table.sql
--
-- Du lieu do view chuan hoa (05, lam sau) sinh ra; Full Load va Near Real-time cung ghi vao bang nay.
-- Chon cot theo nhung gi De yeu cau o Phan 2 (chuan hoa) va Phan 3 (doi soat, BI, API dung lai):
--   * Phan 2: ho ten + khong dau, ngay sinh (+ goc), so dinh danh 12 so, SDT, dan toc, quoc tich,
--             3 nhom dia chi (+ *_GOC), DQ_FLAGS                                   (L293-305)
--   * Phan 3: GIOI_TINH, IS_ALIVE (BI L326), ma cu de tra cuu (API L337),
--             SYNC_DATE + ID lam con tro phan trang (API L339)
-- Index phuc vu API (ho ten, so dinh danh, ma cu, SYNC_DATE) lam o Tuan 3 (De L336), o day chi co PK.

CREATE TABLE DHUB.C360_THONG_TIN_CA_NHAN (
    -- ===== Khoa va truy vet ve dong nguon duoc chon =====
    -- MA_CD = ma so BHXH hien hanh; khoa cua C360, Queue va Near Real-time
    MA_CD               VARCHAR2(30 BYTE)    NOT NULL,
    -- ma cu (API 1 do theo ma cu khi khong thay ma hien hanh)
    MA_CD_OLD           VARCHAR2(30 BYTE),
    -- ho cua dong duoc chon (dong MODIFY_DATE moi nhat) -> doi soat L318
    MA_HO_GD            VARCHAR2(30 BYTE),
    -- ID cua dong nguon duoc chon -> cung SYNC_DATE lam con tro API 4
    ID                  VARCHAR2(40 BYTE),
    -- ===== Ho ten (L294) =====
    -- da cat khoang trang thua o dau / giua / cuoi
    HO_TEN              VARCHAR2(250 BYTE),
    -- khong dau, viet hoa (API 3 tim theo cot nay)
    HO_TEN_KHONG_DAU    VARCHAR2(250 BYTE),
    -- ===== Nhan khau (BI L326) =====
    GIOI_TINH           CHAR(1 BYTE),
    IS_ALIVE            CHAR(1 BYTE),
    -- ===== Ngay sinh (L295) =====
    -- 'YYYYMMDD' / 'YYYYMM' / 'YYYY'; NULL neu sai lich hoac nam ngoai khoang hop ly
    NGAY_SINH           VARCHAR2(8 BYTE),
    NGAY_SINH_GOC       NUMBER,
    -- ===== Dinh danh, lien lac (L296-297) =====
    -- 12 so: lay tu SO_CCCD, khong co 12 so thi xet SO_CMTND
    SO_DINH_DANH        VARCHAR2(12 BYTE),
    -- giu CMND goc: BI can tach "chi co CMND 9 so" voi "trong" (L327)
    SO_CMTND_GOC        VARCHAR2(50 BYTE),
    -- bat dau bang 0, 10 hoac 11 so
    SO_DIEN_THOAI       VARCHAR2(11 BYTE),
    -- ===== Danh muc (L298) =====
    MA_DAN_TOC          VARCHAR2(2 CHAR),
    TEN_DAN_TOC         VARCHAR2(100 CHAR),
    MA_QUOC_TICH        VARCHAR2(2 CHAR),
    TEN_QUOC_TICH       VARCHAR2(100 CHAR),
    -- ===== 3 nhom dia chi (L292-293): chuan (sau map) + goc (nguyen gia tri nguon) =====
    -- Thuong tru
    MA_TINH             VARCHAR2(3 BYTE),
    MA_XA               VARCHAR2(5 BYTE),
    MA_TINH_GOC         VARCHAR2(10 BYTE),
    MA_XA_GOC           VARCHAR2(10 BYTE),
    -- Lien he
    MA_TINH_LH          VARCHAR2(3 BYTE),
    MA_XA_LH            VARCHAR2(5 BYTE),
    MA_TINH_LH_GOC      VARCHAR2(10 BYTE),
    MA_XA_LH_GOC        VARCHAR2(10 BYTE),
    -- Noi khai sinh
    MA_TINH_KS          VARCHAR2(3 BYTE),
    MA_XA_KS            VARCHAR2(5 BYTE),
    MA_TINH_KS_GOC      VARCHAR2(5 BYTE),
    MA_XA_KS_GOC        VARCHAR2(5 BYTE),
    -- ===== Chat luong du lieu (L304) =====
    -- cac ma loi noi bang ';' (vd 'TINH_LECH_XA;SDT_LOI'); NULL = sach hoan toan
    DQ_FLAGS            VARCHAR2(1000 BYTE),
    -- ===== Dong bo =====
    -- thoi diem dong duoc Full Load / Near Real-time ghi (API 4 L339, BI nhom 3)
    SYNC_DATE           DATE                 NOT NULL,
    CONSTRAINT PK_C360_THONG_TIN_CA_NHAN PRIMARY KEY (MA_CD)
);

COMMENT ON TABLE DHUB.C360_THONG_TIN_CA_NHAN IS 'Thong tin ca nhan chuan hoa, moi MA_CD 1 dong';

EXIT;
