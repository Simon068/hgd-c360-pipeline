-- View phục vụ Dashboard BI (Đề Phần 3 mục 2). Thiết kế: docs/Basic_and_Detail_Design.md, Bước 7.1.
-- Chạy bằng user DHUB, sau 00_bi_user.sql (tham số 1 = BI_USER trong docker/.env):
--   docker exec -i -e NLS_LANG=.AL32UTF8 oracle sqlplus dhub/<DST_PASSWORD>@//localhost:1521/FREEPDB1 @/opt/sql/bi/01_bi_views.sql <BI_USER>
--
-- View đọc 2 bảng tổng hợp C360_TH_DAN_CU, C360_TH_DQ (07), không đếm lại C360: ở vài triệu người mỗi lần mở
-- dashboard phải quét C360 hàng chục lần. Full Load tính lại cả bảng, Near Real-time cộng / trừ trong cùng
-- transaction với C360 (09, 10) nên số liệu luôn khớp C360, không cần job làm mới riêng (Đề mục 5: 1-2 phút).
-- Đối soát kiểm lại 2 bảng này (chỉ tiêu BANG_TONG_HOP). Ý nghĩa từng cột: view V_C360_TH_KHOA (09).
-- '-' trong bảng tổng hợp = C360 để NULL.
--
-- Người không map được tỉnh / xã (MA_TINH / MA_XA NULL) xếp vào '(khong xac dinh)', không bỏ đi:
-- tổng trên dashboard luôn bằng số dòng C360.
SET VERIFY OFF

-- Cột tỷ lệ / thời gian (có phần thập phân) ép sang BINARY_DOUBLE: kiểu NUMBER có phần lẻ
-- được driver trả về dạng Decimal và Superset gửi sang trình duyệt thành chuỗi ('55.06'),
-- sắp xếp theo chuỗi thì '100' đứng trước '53.17'. BINARY_DOUBLE trả về số thực.

-- Nhóm 1a. Số người theo tỉnh, xã, nhóm tuổi, giới tính, tình trạng sống
-- Mã tỉnh C360 là 3 số ('001'), danh mục thật là 2 số ('01') -> nối bằng SUBSTR(...,2,2).
CREATE OR REPLACE VIEW DHUB.V_BI_NHAN_KHAU AS
SELECT DECODE(c.MA_TINH, '-', '(khong xac dinh)', c.MA_TINH) AS MA_TINH,
       NVL(t.TEN, '(khong xac dinh)')                        AS TEN_TINH,
       DECODE(c.MA_XA, '-', '(khong xac dinh)', c.MA_XA)     AS MA_XA,
       NVL(x.TEN, '(khong xac dinh)')                        AS TEN_XA,
       c.NHOM_TUOI, c.GIOI_TINH, c.TINH_TRANG_SONG, c.SO_NGUOI
FROM  (SELECT MA_TINH, MA_XA, NHOM_TUOI, GIOI_TINH, TINH_TRANG_SONG, SUM(SO_NGUOI) AS SO_NGUOI
       FROM   DHUB.C360_TH_DAN_CU
       GROUP  BY MA_TINH, MA_XA, NHOM_TUOI, GIOI_TINH, TINH_TRANG_SONG) c
LEFT JOIN DHUB.V_C360_DM_TINH_HL t ON t.MA_DBHC = SUBSTR(c.MA_TINH, 2, 2)
LEFT JOIN DHUB.V_C360_DM_XA_HL   x ON x.MA_DBHC = c.MA_XA;

-- Nhóm 1b. Tỷ lệ có số định danh 12 số / chỉ CMND 9 số / trống, theo tỉnh
-- CO_DINH_DANH, CHI_CMND_9_SO, TRONG. "Chưa có" của Đề = CHI_CMND_9_SO + TRONG.
CREATE OR REPLACE VIEW DHUB.V_BI_DINH_DANH AS
SELECT DECODE(c.MA_TINH, '-', '(khong xac dinh)', c.MA_TINH) AS MA_TINH,
       NVL(t.TEN, '(khong xac dinh)')                        AS TEN_TINH,
       c.LOAI_GIAY_TO, c.SO_NGUOI,
       CAST(ROUND(100 * c.SO_NGUOI / SUM(c.SO_NGUOI) OVER (PARTITION BY c.MA_TINH), 2) AS BINARY_DOUBLE) AS TY_LE
FROM  (SELECT MA_TINH, LOAI_GIAY_TO, SUM(SO_NGUOI) AS SO_NGUOI
       FROM   DHUB.C360_TH_DAN_CU
       GROUP  BY MA_TINH, LOAI_GIAY_TO) c
LEFT JOIN DHUB.V_C360_DM_TINH_HL t ON t.MA_DBHC = SUBSTR(c.MA_TINH, 2, 2);

-- Nhóm 2a. Số dòng và tỷ lệ % theo từng cờ lỗi
-- So khớp cả mã cờ (';X;') để 'XA_KHONG_MAP' không khớp nhầm vào chuỗi khác.
-- Thêm 1 dòng 'SACH_HOAN_TOAN' (không có cờ nào) cho thẻ số lớn trên dashboard.
-- 1 dòng có thể mang nhiều cờ nên tổng các TY_LE có thể vượt 100%.
CREATE OR REPLACE VIEW DHUB.V_BI_DQ_CO AS
WITH f AS (SELECT COLUMN_VALUE AS CO_LOI, ROWNUM AS THU_TU
           FROM   TABLE(SYS.ODCIVARCHAR2LIST(
                      'TINH_KHONG_MAP', 'XA_KHONG_MAP', 'XA_MO_HO', 'TINH_LECH_XA', 'NGAY_SINH_LOI',
                      'SDT_LOI', 'KHONG_SO_DINH_DANH', 'QUOC_TICH_KHONG_MAP', 'DAN_TOC_KHONG_MAP'))),
     k AS (SELECT f.CO_LOI, f.THU_TU,
                  NVL(SUM(CASE WHEN INSTR(';' || c.DQ_FLAGS || ';', ';' || f.CO_LOI || ';') > 0
                               THEN c.SO_NGUOI END), 0) AS SO_DONG,
                  SUM(c.SO_NGUOI) AS TONG_DONG
           FROM   f CROSS JOIN DHUB.C360_TH_DQ c
           GROUP  BY f.CO_LOI, f.THU_TU
           UNION ALL
           SELECT 'SACH_HOAN_TOAN', 0,
                  NVL(SUM(CASE WHEN DQ_FLAGS = '-' THEN SO_NGUOI END), 0), NVL(SUM(SO_NGUOI), 0)
           FROM   DHUB.C360_TH_DQ)
SELECT CO_LOI, THU_TU, SO_DONG, TONG_DONG,
       CAST(ROUND(100 * SO_DONG / NULLIF(TONG_DONG, 0), 2) AS BINARY_DOUBLE) AS TY_LE
FROM   k;

-- Nhóm 2b. Tỷ lệ dòng có lỗi (ít nhất 1 cờ) theo tỉnh
CREATE OR REPLACE VIEW DHUB.V_BI_DQ_TINH AS
SELECT DECODE(c.MA_TINH, '-', '(khong xac dinh)', c.MA_TINH) AS MA_TINH,
       NVL(t.TEN, '(khong xac dinh)')                        AS TEN_TINH,
       c.TONG_DONG, c.SO_DONG_LOI,
       CAST(ROUND(100 * c.SO_DONG_LOI / c.TONG_DONG, 2) AS BINARY_DOUBLE) AS TY_LE_LOI
FROM  (SELECT MA_TINH, SUM(SO_NGUOI) AS TONG_DONG,
              NVL(SUM(CASE WHEN DQ_FLAGS <> '-' THEN SO_NGUOI END), 0) AS SO_DONG_LOI
       FROM   DHUB.C360_TH_DQ
       GROUP  BY MA_TINH) c
LEFT JOIN DHUB.V_C360_DM_TINH_HL t ON t.MA_DBHC = SUBSTR(c.MA_TINH, 2, 2);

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
