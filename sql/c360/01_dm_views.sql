-- View danh mục địa bàn đang hiệu lực trên Mirror (Đề Phần 2 mục 2).
-- Tạo / cập nhật bằng user DHUB:
--   docker exec -i -e NLS_LANG=.AL32UTF8 oracle sqlplus dhub/<DST_PASSWORD>@//localhost:1521/FREEPDB1 @/opt/sql/c360/01_dm_views.sql
--
-- Cấp tỉnh: IS_CAP_XA = 0. Cấp xã: MA_CHA trỏ vào 1 tỉnh cũng đang hiệu lực.
-- Danh mục thật khác mô tả ở Đề mục 2.4: không có cột STATUS, mã tỉnh 2 số ('01'), MA_CHA của tỉnh
-- là '0003' chứ không NULL, nên không lọc / nhận diện tỉnh bằng STATUS hay MA_CHA IS NULL.
-- MA_DBHC_SN (mã địa bàn sáp nhập) = các mã cũ đã gộp vào đơn vị này, cách nhau ';'
--   vd xã '00004' -> '00013;00004;00019;00022', tỉnh '33' -> '33;34'.
-- View chỉ lọc; tách MA_DBHC_SN làm một lần khi làm mới Map (03).


-- V_C360_DM_DBHC_HL: mọi dòng danh mục (cả tỉnh lẫn xã) đang hiệu lực. Điều kiện hiệu lực chỉ đặt ở view này.
-- Mốc NGAY_HIEU_LUC / NGAY_HET_HIEU_LUC (TIMESTAMP không múi giờ) là giờ Việt Nam; container Oracle
-- chạy giờ Việt Nam nên SYSDATE cũng là giờ Việt Nam.
-- So với SYSDATE, không so với SYSTIMESTAMP: SYSTIMESTAMP có múi giờ nên Oracle gán múi giờ của session
-- cho cột, kết quả đổi theo công cụ chạy (DBeaver / sqlplus).
CREATE OR REPLACE VIEW DHUB.V_C360_DM_DBHC_HL AS
SELECT MA_DBHC, MA_CHA, TEN, MA_DBHC_SN, IS_CAP_XA
FROM   DHUB.MIR_VSS_DM_DBHC
WHERE  TINH_TRANG = '1'
  -- đã bắt đầu hiệu lực (NULL = không ghi ngày bắt đầu, coi như đã hiệu lực)
  AND  (NGAY_HIEU_LUC IS NULL OR NGAY_HIEU_LUC <= SYSDATE)
  -- chưa hết hiệu lực (NULL = chưa hết)
  AND  (NGAY_HET_HIEU_LUC IS NULL OR NGAY_HET_HIEU_LUC > SYSDATE);


-- V_C360_DM_TINH_HL: các tỉnh đang hiệu lực.
CREATE OR REPLACE VIEW DHUB.V_C360_DM_TINH_HL AS
SELECT MA_DBHC, TEN, MA_DBHC_SN
FROM   DHUB.V_C360_DM_DBHC_HL
WHERE  IS_CAP_XA = 0;


-- V_C360_DM_XA_HL: các xã đang hiệu lực và có tỉnh cha cũng đang hiệu lực.
CREATE OR REPLACE VIEW DHUB.V_C360_DM_XA_HL AS
SELECT x.MA_DBHC, x.MA_CHA, x.TEN, x.MA_DBHC_SN
FROM   DHUB.V_C360_DM_DBHC_HL x
JOIN   DHUB.V_C360_DM_TINH_HL t ON t.MA_DBHC = x.MA_CHA
WHERE  x.IS_CAP_XA = 1;

EXIT;
