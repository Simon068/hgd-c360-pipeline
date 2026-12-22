-- View phuc vu Dashboard BI (De Phan 3 muc 2). Thiet ke: docs/Basic_and_Detail_Design.md, Buoc 7.1.
-- Chay bang user DHUB, sau 00_bi_user.sql (tham so 1 = BI_USER trong docker/.env):
--   docker exec -i oracle sqlplus dhub/<DST_PASSWORD>@//localhost:1521/FREEPDB1 @/opt/sql/bi/01_bi_views.sql <BI_USER>
--
-- Dung VIEW, khong dung bang tong hop: view tinh lai moi lan BI truy van nen luon khop C360,
-- khong co job lam moi cong them vao yeu cau "1-2 phut" (De muc 5).
-- View chi doc C360, Sync Log va danh muc dia ban; khong doc Mirror.
--
-- Nguoi khong map duoc tinh / xa (MA_TINH / MA_XA NULL) xep vao '(khong xac dinh)', KHONG bo di:
-- tong tren dashboard luon bang so dong C360.
SET VERIFY OFF

-- Cot ty le / thoi gian (co phan thap phan) ep sang BINARY_DOUBLE: kieu NUMBER co phan le
-- duoc driver tra ve dang Decimal va Superset gui sang trinh duyet thanh CHUOI ('55.06'),
-- sap xep theo chuoi thi '100' dung truoc '53.17'. BINARY_DOUBLE tra ve so thuc.

-- ===== Nhom 1a. So nguoi theo tinh, xa, nhom tuoi, gioi tinh, tinh trang song =====
-- Ma tinh C360 la 3 so ('001'), danh muc la 2 so '01' (QA #3) -> noi bang SUBSTR(...,2,2).
-- Tuoi = nam hien tai - 4 ky tu dau NGAY_SINH (cot co the chi co YYYY hoac YYYYMM).
-- Quy uoc du lieu gia lap (generator/citizens.py): GIOI_TINH '1' nam, '0' nu; IS_ALIVE '1' con song.
CREATE OR REPLACE VIEW DHUB.V_BI_NHAN_KHAU AS
SELECT NVL(c.MA_TINH, '(khong xac dinh)') AS MA_TINH,
       NVL(t.TEN, '(khong xac dinh)')     AS TEN_TINH,
       NVL(c.MA_XA, '(khong xac dinh)')   AS MA_XA,
       NVL(x.TEN, '(khong xac dinh)')     AS TEN_XA,
       c.NHOM_TUOI, c.GIOI_TINH, c.TINH_TRANG_SONG,
       COUNT(*) AS SO_NGUOI
FROM  (SELECT MA_TINH, MA_XA,
              CASE WHEN NGAY_SINH IS NULL THEN 'Khong ro'
                   WHEN EXTRACT(YEAR FROM SYSDATE) - TO_NUMBER(SUBSTR(NGAY_SINH, 1, 4)) >= 80 THEN '80+'
                   ELSE TO_CHAR(10 * FLOOR(GREATEST(EXTRACT(YEAR FROM SYSDATE)
                                                    - TO_NUMBER(SUBSTR(NGAY_SINH, 1, 4)), 0) / 10))
                        || '-' ||
                        TO_CHAR(10 * FLOOR(GREATEST(EXTRACT(YEAR FROM SYSDATE)
                                                    - TO_NUMBER(SUBSTR(NGAY_SINH, 1, 4)), 0) / 10) + 9)
              END AS NHOM_TUOI,
              CASE GIOI_TINH WHEN '1' THEN 'Nam' WHEN '0' THEN 'Nu' ELSE 'Khong ro' END AS GIOI_TINH,
              CASE IS_ALIVE WHEN '1' THEN 'Con song' WHEN '0' THEN 'Da mat' ELSE 'Khong ro' END
                  AS TINH_TRANG_SONG
       FROM   DHUB.C360_THONG_TIN_CA_NHAN) c
LEFT JOIN DHUB.V_C360_DM_TINH_HL t ON t.MA_DBHC = SUBSTR(c.MA_TINH, 2, 2)
LEFT JOIN DHUB.V_C360_DM_XA_HL   x ON x.MA_DBHC = c.MA_XA
GROUP BY c.MA_TINH, t.TEN, c.MA_XA, x.TEN, c.NHOM_TUOI, c.GIOI_TINH, c.TINH_TRANG_SONG;

-- ===== Nhom 1b. Ty le co so dinh danh 12 so / chi CMND 9 so / trong, theo tinh =====
-- CO_DINH_DANH : SO_DINH_DANH da chuan hoa 12 so o view 05.
-- CHI_CMND_9_SO: chua co dinh danh, SO_CMTND_GOC la 9 chu so.
-- TRONG        : con lai. "Chua co" cua De = CHI_CMND_9_SO + TRONG.
CREATE OR REPLACE VIEW DHUB.V_BI_DINH_DANH AS
SELECT MA_TINH, TEN_TINH, LOAI_GIAY_TO, SO_NGUOI,
       CAST(ROUND(100 * SO_NGUOI / SUM(SO_NGUOI) OVER (PARTITION BY MA_TINH), 2) AS BINARY_DOUBLE) AS TY_LE
FROM  (SELECT NVL(c.MA_TINH, '(khong xac dinh)') AS MA_TINH,
              NVL(t.TEN, '(khong xac dinh)')     AS TEN_TINH,
              CASE WHEN c.SO_DINH_DANH IS NOT NULL THEN 'CO_DINH_DANH'
                   WHEN REGEXP_LIKE(NVL(TRIM(c.SO_CMTND_GOC), '-'), '^[0-9]{9}$') THEN 'CHI_CMND_9_SO'
                   ELSE 'TRONG'
              END AS LOAI_GIAY_TO,
              COUNT(*) AS SO_NGUOI
       FROM   DHUB.C360_THONG_TIN_CA_NHAN c
       LEFT JOIN DHUB.V_C360_DM_TINH_HL t ON t.MA_DBHC = SUBSTR(c.MA_TINH, 2, 2)
       GROUP BY c.MA_TINH, t.TEN,
                CASE WHEN c.SO_DINH_DANH IS NOT NULL THEN 'CO_DINH_DANH'
                     WHEN REGEXP_LIKE(NVL(TRIM(c.SO_CMTND_GOC), '-'), '^[0-9]{9}$') THEN 'CHI_CMND_9_SO'
                     ELSE 'TRONG'
                END);

-- ===== Nhom 2a. So dong va ty le % theo tung co loi =====
-- So khop ca ma co (';X;') de 'XA_KHONG_MAP' khong khop nham vao chuoi khac.
-- Them 1 dong 'SACH_HOAN_TOAN' (khong co co nao) cho the so lon tren dashboard.
-- 1 dong co the mang nhieu co -> tong cac TY_LE co the vuot 100%.
CREATE OR REPLACE VIEW DHUB.V_BI_DQ_CO AS
WITH f AS (SELECT COLUMN_VALUE AS CO_LOI, ROWNUM AS THU_TU
           FROM   TABLE(SYS.ODCIVARCHAR2LIST(
                      'TINH_KHONG_MAP', 'XA_KHONG_MAP', 'XA_MO_HO', 'TINH_LECH_XA', 'NGAY_SINH_LOI',
                      'SDT_LOI', 'KHONG_SO_DINH_DANH', 'QUOC_TICH_KHONG_MAP', 'DAN_TOC_KHONG_MAP')))
SELECT f.CO_LOI, f.THU_TU,
       COUNT(CASE WHEN INSTR(';' || c.DQ_FLAGS || ';', ';' || f.CO_LOI || ';') > 0 THEN 1 END) AS SO_DONG,
       COUNT(*) AS TONG_DONG,
       CAST(ROUND(100 * COUNT(CASE WHEN INSTR(';' || c.DQ_FLAGS || ';', ';' || f.CO_LOI || ';') > 0 THEN 1 END)
                  / COUNT(*), 2) AS BINARY_DOUBLE) AS TY_LE
FROM   f CROSS JOIN DHUB.C360_THONG_TIN_CA_NHAN c
GROUP  BY f.CO_LOI, f.THU_TU
UNION ALL
SELECT 'SACH_HOAN_TOAN', 0,
       COUNT(CASE WHEN DQ_FLAGS IS NULL THEN 1 END), COUNT(*),
       CAST(ROUND(100 * COUNT(CASE WHEN DQ_FLAGS IS NULL THEN 1 END) / NULLIF(COUNT(*), 0), 2) AS BINARY_DOUBLE)
FROM   DHUB.C360_THONG_TIN_CA_NHAN;

-- ===== Nhom 2b. Ty le dong co loi (it nhat 1 co) theo tinh =====
CREATE OR REPLACE VIEW DHUB.V_BI_DQ_TINH AS
SELECT NVL(c.MA_TINH, '(khong xac dinh)') AS MA_TINH,
       NVL(t.TEN, '(khong xac dinh)')     AS TEN_TINH,
       COUNT(*)          AS TONG_DONG,
       COUNT(c.DQ_FLAGS) AS SO_DONG_LOI,
       CAST(ROUND(100 * COUNT(c.DQ_FLAGS) / COUNT(*), 2) AS BINARY_DOUBLE) AS TY_LE_LOI
FROM   DHUB.C360_THONG_TIN_CA_NHAN c
LEFT JOIN DHUB.V_C360_DM_TINH_HL t ON t.MA_DBHC = SUBSTR(c.MA_TINH, 2, 2)
GROUP  BY c.MA_TINH, t.TEN;

-- ===== Nhom 3. Lich su cac lo dong bo (moi dong = 1 lo trong Sync Log) =====
-- PHUT: cat BAT_DAU ve phut -> "so khoa bien dong moi phut" = SUM(SO_KHOA) theo PHUT
-- (1 phut co the co nhieu lo). Dashboard loc LOAI = 'NEAR_REAL_TIME'; dong FULL_LOAD giu de tra cuu.
-- Procedure chi ghi log khi lo co khoa: phut khong co bien dong thi khong co dong.
CREATE OR REPLACE VIEW DHUB.V_BI_SYNC AS
SELECT ID, LOAI, BAT_DAU, KET_THUC,
       TRUNC(CAST(BAT_DAU AS DATE), 'MI') AS PHUT,
       TRANG_THAI, SO_KHOA, SO_MERGE, SO_DELETE,
       CAST(ROUND(EXTRACT(DAY    FROM (KET_THUC - BAT_DAU)) * 86400
                + EXTRACT(HOUR   FROM (KET_THUC - BAT_DAU)) * 3600
                + EXTRACT(MINUTE FROM (KET_THUC - BAT_DAU)) * 60
                + EXTRACT(SECOND FROM (KET_THUC - BAT_DAU)), 3) AS BINARY_DOUBLE) AS THOI_GIAN_GIAY,
       LOI
FROM   DHUB.C360_SYNC_LOG;

-- User BI chi doc duoc 5 view nay.
GRANT SELECT ON DHUB.V_BI_NHAN_KHAU TO &1;
GRANT SELECT ON DHUB.V_BI_DINH_DANH TO &1;
GRANT SELECT ON DHUB.V_BI_DQ_CO     TO &1;
GRANT SELECT ON DHUB.V_BI_DQ_TINH   TO &1;
GRANT SELECT ON DHUB.V_BI_SYNC      TO &1;

EXIT;
