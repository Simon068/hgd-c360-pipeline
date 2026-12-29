-- View bổ sung cho dashboard tổng quan (3 tab: nhân khẩu, chất lượng dữ liệu, đồng bộ và đối soát).
-- Thiết kế: docs/Basic_and_Detail_Design.md, Bước 7.1.
-- Chạy bằng user DHUB, sau 01_bi_views.sql (tham số 1 = BI_USER trong docker/.env):
--   docker exec -i -e NLS_LANG=.AL32UTF8 oracle sqlplus dhub/<DST_PASSWORD>@//localhost:1521/FREEPDB1 @/opt/sql/bi/02_bi_views_bo_sung.sql <BI_USER>
--
-- Cùng quy ước với 01_bi_views.sql: là VIEW (luôn khớp C360), người không map được tỉnh / xã xếp vào
-- '(khong xac dinh)', cột tỷ lệ ép BINARY_DOUBLE.
SET VERIFY OFF

-- Dân cư theo xã: gộp các chiều của V_BI_NHAN_KHAU (nhóm tuổi, giới tính, tình trạng sống) và
-- V_BI_DINH_DANH (loại giấy tờ) vào 1 view, để mọi biểu đồ tab 1 dùng chung 1 dataset và
-- cùng chịu 3 bộ lọc tỉnh, loại giấy tờ, tình trạng sống. Quy tắc từng cột giống hệt 01_bi_views.sql.
CREATE OR REPLACE VIEW DHUB.V_BI_DAN_CU AS
SELECT MA_TINH, TEN_TINH, MA_XA, TEN_XA, NHOM_TUOI, GIOI_TINH, TINH_TRANG_SONG, LOAI_GIAY_TO,
       COUNT(*) AS SO_NGUOI
FROM  (SELECT NVL(c.MA_TINH, '(khong xac dinh)') AS MA_TINH,
              NVL(t.TEN, '(khong xac dinh)')     AS TEN_TINH,
              NVL(c.MA_XA, '(khong xac dinh)')   AS MA_XA,
              NVL(x.TEN, '(khong xac dinh)')     AS TEN_XA,
              CASE WHEN c.NGAY_SINH IS NULL THEN 'Khong ro'
                   WHEN EXTRACT(YEAR FROM SYSDATE) - TO_NUMBER(SUBSTR(c.NGAY_SINH, 1, 4)) >= 80 THEN '80+'
                   ELSE TO_CHAR(10 * FLOOR(GREATEST(EXTRACT(YEAR FROM SYSDATE)
                                                    - TO_NUMBER(SUBSTR(c.NGAY_SINH, 1, 4)), 0) / 10))
                        || '-' ||
                        TO_CHAR(10 * FLOOR(GREATEST(EXTRACT(YEAR FROM SYSDATE)
                                                    - TO_NUMBER(SUBSTR(c.NGAY_SINH, 1, 4)), 0) / 10) + 9)
              END AS NHOM_TUOI,
              CASE c.GIOI_TINH WHEN '1' THEN 'Nam' WHEN '0' THEN 'Nu' ELSE 'Khong ro' END AS GIOI_TINH,
              CASE c.IS_ALIVE WHEN '1' THEN 'Con song' WHEN '0' THEN 'Da mat' ELSE 'Khong ro' END
                  AS TINH_TRANG_SONG,
              CASE WHEN c.SO_DINH_DANH IS NOT NULL THEN 'CO_DINH_DANH'
                   WHEN REGEXP_LIKE(NVL(TRIM(c.SO_CMTND_GOC), '-'), '^[0-9]{9}$') THEN 'CHI_CMND_9_SO'
                   ELSE 'TRONG'
              END AS LOAI_GIAY_TO
       FROM   DHUB.C360_THONG_TIN_CA_NHAN c
       LEFT JOIN DHUB.V_C360_DM_TINH_HL t ON t.MA_DBHC = SUBSTR(c.MA_TINH, 2, 2)
       LEFT JOIN DHUB.V_C360_DM_XA_HL   x ON x.MA_DBHC = c.MA_XA)
GROUP  BY MA_TINH, TEN_TINH, MA_XA, TEN_XA, NHOM_TUOI, GIOI_TINH, TINH_TRANG_SONG, LOAI_GIAY_TO;

-- Cờ lỗi theo tỉnh, mỗi (tỉnh, cờ) 1 dòng.
--   THU_TU 1-9: 9 cờ, cùng thứ tự với V_BI_DQ_CO
--   THU_TU 0  : SACH_HOAN_TOAN, không có cờ nào
--   THU_TU 10 : CO_IT_NHAT_1_LOI, có ít nhất 1 cờ
-- TONG_DONG lặp lại tổng số người của tỉnh ở mọi dòng: lọc 1 cờ rồi lấy SUM(SO_DONG) / SUM(TONG_DONG)
-- thì ra đúng tỷ lệ của bất kỳ nhóm tỉnh nào đang được chọn trên dashboard.
-- Cờ tỉnh / xã bật khi lỗi ở bất kỳ nhóm nào trong 3 nhóm địa chỉ, còn MA_TINH của dòng là tỉnh thường
-- trú, nên tỉnh có thật vẫn có thể có người mang cờ TINH_KHONG_MAP.
-- Danh sách 9 cờ và thứ tự viết ở 8 nơi, thêm / bớt cờ phải sửa đủ cả 8: sql/c360/05_v_chuan_hoa.sql
-- (nơi gắn cờ), V_BI_DQ_CO trong 01_bi_views.sql, view này, sql/recon/02_recon_procedure.sql; trong
-- docker/superset/dashboard/: nhãn CO_LOI_HT và CO_LOI_TL của dataset v_bi_dq_co, CO_LOI_HT của dataset
-- v_bi_dq_tinh_co, 9 cột của chart ma trận lỗi charts/tq_233.yaml.
CREATE OR REPLACE VIEW DHUB.V_BI_DQ_TINH_CO AS
WITH f AS (SELECT COLUMN_VALUE AS CO_LOI, ROWNUM AS THU_TU
           FROM   TABLE(SYS.ODCIVARCHAR2LIST(
                      'TINH_KHONG_MAP', 'XA_KHONG_MAP', 'XA_MO_HO', 'TINH_LECH_XA', 'NGAY_SINH_LOI',
                      'SDT_LOI', 'KHONG_SO_DINH_DANH', 'QUOC_TICH_KHONG_MAP', 'DAN_TOC_KHONG_MAP'))),
     c AS (SELECT NVL(n.MA_TINH, '(khong xac dinh)') AS MA_TINH,
                  NVL(t.TEN, '(khong xac dinh)')     AS TEN_TINH,
                  n.DQ_FLAGS
           FROM   DHUB.C360_THONG_TIN_CA_NHAN n
           LEFT JOIN DHUB.V_C360_DM_TINH_HL t ON t.MA_DBHC = SUBSTR(n.MA_TINH, 2, 2))
SELECT c.MA_TINH, c.TEN_TINH, f.CO_LOI, f.THU_TU,
       COUNT(CASE WHEN INSTR(';' || c.DQ_FLAGS || ';', ';' || f.CO_LOI || ';') > 0 THEN 1 END) AS SO_DONG,
       COUNT(*) AS TONG_DONG
FROM   f CROSS JOIN c
GROUP  BY c.MA_TINH, c.TEN_TINH, f.CO_LOI, f.THU_TU
UNION ALL
SELECT MA_TINH, TEN_TINH, 'SACH_HOAN_TOAN', 0, COUNT(CASE WHEN DQ_FLAGS IS NULL THEN 1 END), COUNT(*)
FROM   c
GROUP  BY MA_TINH, TEN_TINH
UNION ALL
SELECT MA_TINH, TEN_TINH, 'CO_IT_NHAT_1_LOI', 10, COUNT(DQ_FLAGS), COUNT(*)
FROM   c
GROUP  BY MA_TINH, TEN_TINH;

-- Hàng đợi Near Real-time, đúng 1 dòng. Chỉ trả số đếm, không trả MA_CD cho user BI.
-- SO_MA_CHO đếm mã khác nhau: 1 người đổi 3 lần có 3 dòng trong Queue nhưng chỉ xử lý 1 lần.
CREATE OR REPLACE VIEW DHUB.V_BI_QUEUE AS
SELECT COUNT(DISTINCT MA_CD) AS SO_MA_CHO,
       COUNT(*)              AS SO_DONG_CHO,
       MIN(CREATED_DATE)     AS CHO_TU
FROM   DHUB.C360_QUEUE;

-- Lịch sử đối soát: mỗi lần chạy RECON_CHAY 1 dòng, các chỉ tiêu của RECON_KET_QUA trải ngang.
-- LECH_NGUON_MIRROR cộng chênh lệch tuyệt đối của từng mã tỉnh (không lấy dòng TONG: +1 tỉnh này,
-- -1 tỉnh kia thì tổng vẫn bằng 0).
-- DO_LECH = lệch Nguồn - Mirror + lệch Mirror - C360 + số người còn sót. Mỗi tầng lấy số lớn hơn giữa
-- số bản ghi khác nội dung và cách đếm số lượng / mẫu: 1 dòng thiếu nằm trong cả hai, cộng lại thì đếm 2 lần.
-- Lần chạy cũ chưa có chỉ tiêu NOI_DUNG thì chỉ còn cách đếm số lượng / mẫu.
-- Không trả GHI_CHU: cột này có danh sách MA_CD.
CREATE OR REPLACE VIEW DHUB.V_BI_RECON AS
SELECT ID, BAT_DAU, KET_THUC, THOI_GIAN_GIAY, KET_QUA, LOI,
       SO_DONG_NGUON, SO_DONG_MIRROR, LECH_NGUON_MIRROR, SO_TINH_LECH, DO_TRE_GIAY,
       SO_CD_MIRROR, SO_CD_C360, SO_MAU, SO_MAU_KHOP, SO_CON_SOT, TY_LE_SACH, SO_KIEM_TRA_LECH,
       GREATEST(LECH_NGUON_MIRROR, NVL(ND_NGUON_MIRROR, 0))
       + GREATEST(ABS(SO_CD_MIRROR - SO_CD_C360) + (SO_MAU - SO_MAU_KHOP), NVL(ND_MIRROR_C360, 0))
       + SO_CON_SOT AS DO_LECH
FROM  (SELECT r.ID, r.BAT_DAU, r.KET_THUC,
              ROUND((r.KET_THUC - r.BAT_DAU) * 86400) AS THOI_GIAN_GIAY,
              r.KET_QUA, r.LOI,
              MAX(CASE WHEN k.CHI_TIEU = 'SO_DONG' AND k.PHAM_VI = 'TONG' THEN k.GIA_TRI_1 END) AS SO_DONG_NGUON,
              MAX(CASE WHEN k.CHI_TIEU = 'SO_DONG' AND k.PHAM_VI = 'TONG' THEN k.GIA_TRI_2 END) AS SO_DONG_MIRROR,
              SUM(CASE WHEN k.CHI_TIEU = 'SO_DONG' AND k.PHAM_VI <> 'TONG'
                       THEN ABS(k.GIA_TRI_1 - k.GIA_TRI_2) END) AS LECH_NGUON_MIRROR,
              COUNT(CASE WHEN k.CHI_TIEU = 'SO_DONG' AND k.PHAM_VI <> 'TONG' AND k.KET_QUA = 'LECH'
                         THEN 1 END) AS SO_TINH_LECH,
              MAX(CASE WHEN k.CHI_TIEU = 'DO_TRE_GIAY' THEN k.GIA_TRI_2 END) AS DO_TRE_GIAY,
              MAX(CASE WHEN k.CHI_TIEU = 'SO_CONG_DAN' THEN k.GIA_TRI_1 END) AS SO_CD_MIRROR,
              MAX(CASE WHEN k.CHI_TIEU = 'SO_CONG_DAN' THEN k.GIA_TRI_2 END) AS SO_CD_C360,
              MAX(CASE WHEN k.CHI_TIEU = 'NHIEU_HO_MAU' THEN k.GIA_TRI_1 END) AS SO_MAU,
              MAX(CASE WHEN k.CHI_TIEU = 'NHIEU_HO_MAU' THEN k.GIA_TRI_2 END) AS SO_MAU_KHOP,
              MAX(CASE WHEN k.NHOM = 'NGUON_MIRROR' AND k.CHI_TIEU = 'NOI_DUNG' THEN k.GIA_TRI_2 END) AS ND_NGUON_MIRROR,
              MAX(CASE WHEN k.NHOM = 'MIRROR_C360' AND k.CHI_TIEU = 'NOI_DUNG' THEN k.GIA_TRI_2 END) AS ND_MIRROR_C360,
              MAX(CASE WHEN k.CHI_TIEU = 'CON_SOT' THEN k.GIA_TRI_2 END) AS SO_CON_SOT,
              CAST(ROUND(100 * MAX(CASE WHEN k.CHI_TIEU = 'SACH_HOAN_TOAN' THEN k.GIA_TRI_2 END)
                             / NULLIF(MAX(CASE WHEN k.CHI_TIEU = 'SACH_HOAN_TOAN' THEN k.GIA_TRI_1 END), 0), 2)
                   AS BINARY_DOUBLE) AS TY_LE_SACH,
              COUNT(CASE WHEN k.KET_QUA = 'LECH' THEN 1 END) AS SO_KIEM_TRA_LECH
       FROM   DHUB.RECON_RUN r
       LEFT JOIN DHUB.RECON_KET_QUA k ON k.RUN_ID = r.ID
       GROUP  BY r.ID, r.BAT_DAU, r.KET_THUC, r.KET_QUA, r.LOI);

GRANT SELECT ON DHUB.V_BI_DAN_CU       TO &1;
GRANT SELECT ON DHUB.V_BI_DQ_TINH_CO   TO &1;
GRANT SELECT ON DHUB.V_BI_QUEUE        TO &1;
GRANT SELECT ON DHUB.V_BI_RECON        TO &1;

EXIT;
