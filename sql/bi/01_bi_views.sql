-- View phục vụ Dashboard BI (Đề Phần 3 mục 2). Thiết kế: docs/Basic_and_Detail_Design.md, Bước 7.1.
-- Chạy bằng user DHUB, sau 00_bi_user.sql (tham số 1 = BI_USER trong docker/.env):
--   docker exec -i -e NLS_LANG=.AL32UTF8 oracle sqlplus dhub/<DST_PASSWORD>@//localhost:1521/FREEPDB1 @/opt/sql/bi/01_bi_views.sql <BI_USER>
--
-- Dùng VIEW, không dùng bảng tổng hợp: view tính lại mỗi lần BI truy vấn nên luôn khớp C360,
-- không có job làm mới cộng thêm vào yêu cầu "1-2 phút" (Đề mục 5).
-- View đọc C360, Sync Log và view danh mục địa bàn (01_dm_views.sql, đọc bảng danh mục trên Mirror).
--
-- Người không map được tỉnh / xã (MA_TINH / MA_XA NULL) xếp vào '(khong xac dinh)', không bỏ đi:
-- tổng trên dashboard luôn bằng số dòng C360.
SET VERIFY OFF

-- Cột tỷ lệ / thời gian (có phần thập phân) ép sang BINARY_DOUBLE: kiểu NUMBER có phần lẻ
-- được driver trả về dạng Decimal và Superset gửi sang trình duyệt thành chuỗi ('55.06'),
-- sắp xếp theo chuỗi thì '100' đứng trước '53.17'. BINARY_DOUBLE trả về số thực.

-- Nhóm 1a. Số người theo tỉnh, xã, nhóm tuổi, giới tính, tình trạng sống
-- Mã tỉnh C360 là 3 số ('001'), danh mục thật là 2 số ('01') -> nối bằng SUBSTR(...,2,2).
-- Tuổi = năm hiện tại - 4 ký tự đầu NGAY_SINH (cột có thể chỉ có YYYY hoặc YYYYMM).
-- Quy ước dữ liệu giả lập (generator/citizens.py): GIOI_TINH '1' nam, '0' nữ; IS_ALIVE '1' còn sống.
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

-- Nhóm 1b. Tỷ lệ có số định danh 12 số / chỉ CMND 9 số / trống, theo tỉnh
-- CO_DINH_DANH : SO_DINH_DANH đã chuẩn hóa 12 số ở view 05.
-- CHI_CMND_9_SO: chưa có định danh, SO_CMTND_GOC là 9 chữ số.
-- TRONG        : còn lại. "Chưa có" của Đề = CHI_CMND_9_SO + TRONG.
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

-- Nhóm 2a. Số dòng và tỷ lệ % theo từng cờ lỗi
-- So khớp cả mã cờ (';X;') để 'XA_KHONG_MAP' không khớp nhầm vào chuỗi khác.
-- Thêm 1 dòng 'SACH_HOAN_TOAN' (không có cờ nào) cho thẻ số lớn trên dashboard.
-- 1 dòng có thể mang nhiều cờ nên tổng các TY_LE có thể vượt 100%.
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

-- Nhóm 2b. Tỷ lệ dòng có lỗi (ít nhất 1 cờ) theo tỉnh
CREATE OR REPLACE VIEW DHUB.V_BI_DQ_TINH AS
SELECT NVL(c.MA_TINH, '(khong xac dinh)') AS MA_TINH,
       NVL(t.TEN, '(khong xac dinh)')     AS TEN_TINH,
       COUNT(*)          AS TONG_DONG,
       COUNT(c.DQ_FLAGS) AS SO_DONG_LOI,
       CAST(ROUND(100 * COUNT(c.DQ_FLAGS) / COUNT(*), 2) AS BINARY_DOUBLE) AS TY_LE_LOI
FROM   DHUB.C360_THONG_TIN_CA_NHAN c
LEFT JOIN DHUB.V_C360_DM_TINH_HL t ON t.MA_DBHC = SUBSTR(c.MA_TINH, 2, 2)
GROUP  BY c.MA_TINH, t.TEN;

-- Nhóm 3. Lịch sử các lô đồng bộ (mỗi dòng = 1 lô trong Sync Log)
-- PHUT: cắt BAT_DAU về phút -> "số khóa biến động mỗi phút" = SUM(SO_KHOA) theo PHUT
-- (1 phút có thể có nhiều lô). Dashboard lọc LOAI = 'NEAR_REAL_TIME'; dòng FULL_LOAD giữ để tra cứu.
-- Procedure chỉ ghi log khi lô có khóa: phút không có biến động thì không có dòng.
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

-- Quyền SELECT cho user BI trên 5 view của file này; 4 view bổ sung cấp ở 02_bi_views_bo_sung.sql.
GRANT SELECT ON DHUB.V_BI_NHAN_KHAU TO &1;
GRANT SELECT ON DHUB.V_BI_DINH_DANH TO &1;
GRANT SELECT ON DHUB.V_BI_DQ_CO     TO &1;
GRANT SELECT ON DHUB.V_BI_DQ_TINH   TO &1;
GRANT SELECT ON DHUB.V_BI_SYNC      TO &1;

EXIT;
