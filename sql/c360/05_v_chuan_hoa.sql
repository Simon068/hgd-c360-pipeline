-- View chuẩn hóa C360 và gắn cờ DQ_FLAGS (Đề Phần 2 mục 2-4).
-- Tạo / cập nhật bằng user DHUB:
--   docker exec -i -e NLS_LANG=.AL32UTF8 oracle sqlplus dhub/<DST_PASSWORD>@//localhost:1521/FREEPDB1 @/opt/sql/c360/05_v_chuan_hoa.sql
--
-- Đầu vào: view 04 (mỗi MA_CD 1 dòng hợp lệ mới nhất), 2 bảng Map, danh mục dân tộc, quốc tịch.
-- Đầu ra: mỗi MA_CD 1 dòng, đúng tên và thứ tự cột của C360_THONG_TIN_CA_NHAN, trừ SYNC_DATE (job nạp ghi).
-- Full Load và Near Real-time đều đọc view này, logic chuẩn hóa chỉ nằm ở một chỗ (Đề Phần 2 mục 5).
-- Chỉ LEFT JOIN theo khóa duy nhất nên không mất dòng, không nhân đôi dòng.
-- Không ra giá trị chuẩn thì để NULL và gắn cờ, không đẩy giá trị gốc sang cột chuẩn.
-- Cờ chỉ báo giá trị SAI: nguồn để trống thì cột chuẩn cũng NULL và không gắn cờ. Ngoại lệ KHONG_SO_DINH_DANH
-- (thiếu số định danh chính là lỗi). '00TTT' / '000' / '00' là có khai báo nhưng không xác định được tỉnh:
-- gắn TINH_KHONG_MAP nếu xã cũng không cho ra tỉnh.
--
-- Mã cờ (tên theo Đề Phần 3 mục 2; 2 cờ cuối do Đề Phần 2 mục 4 yêu cầu, đặt tên theo mẫu *_KHONG_MAP):
--   TINH_KHONG_MAP, XA_KHONG_MAP, XA_MO_HO, TINH_LECH_XA: bật khi bất kỳ nhóm nào trong 3 nhóm địa chỉ lỗi
--   NGAY_SINH_LOI, SDT_LOI, KHONG_SO_DINH_DANH, QUOC_TICH_KHONG_MAP, DAN_TOC_KHONG_MAP

CREATE OR REPLACE VIEW DHUB.V_C360_CHUAN_HOA AS
WITH
-- Bước 1: đưa giá trị nguồn về dạng tra cứu được
b1 AS (
    SELECT v.MA_CD, v.MA_CD_OLD, v.MA_HO_GD, v.ID, v.GIOI_TINH, v.IS_ALIVE,
           v.NGAY_SINH, v.SO_CMTND, v.DM_DAN_TOC_ID,
           v.MA_TINH, v.MA_XA, v.MA_TINH_LH, v.MA_XA_LH, v.MA_TINH_KS, v.MA_XA_KS,
           -- danh mục lưu mã chữ hoa, nguồn có thể ghi 'vn'
           UPPER(TRIM(v.QUOC_TICH))                          AS QUOC_TICH,
           -- giấy tờ, SĐT: bỏ dấu cách, chấm, gạch, dấu +; giữ chữ cái để giá trị có chữ vẫn bị coi là sai
           REGEXP_REPLACE(v.SO_CCCD,  '[^[:alnum:]]', '')    AS CCCD,
           REGEXP_REPLACE(v.SO_CMTND, '[^[:alnum:]]', '')    AS CMTND,
           TO_CHAR(v.NGAY_SINH)                              AS NS,
           TRIM(REGEXP_REPLACE(v.HO_TEN, '[[:space:]]+', ' ')) AS HO_TEN,
           REGEXP_REPLACE(v.PHONE_NUMBER, '[^[:alnum:]]', '') AS SDT,
           -- khóa xã 5 số: bù số 0 bị mất ('4' -> '00004'), bỏ khoảng trắng 2 đầu; kiểm tra dạng trước vì LPAD cắt chuỗi dài hơn 5
           CASE WHEN REGEXP_LIKE(TRIM(v.MA_XA),    '^[0-9]{1,5}$') THEN LPAD(TRIM(v.MA_XA),    5, '0') END AS K_XA,
           CASE WHEN REGEXP_LIKE(TRIM(v.MA_XA_LH), '^[0-9]{1,5}$') THEN LPAD(TRIM(v.MA_XA_LH), 5, '0') END AS K_XA_LH,
           CASE WHEN REGEXP_LIKE(TRIM(v.MA_XA_KS), '^[0-9]{1,5}$') THEN LPAD(TRIM(v.MA_XA_KS), 5, '0') END AS K_XA_KS,
           -- khóa tỉnh 2 số: '01TTT' / '001' / '01' / '1' -> '01'; '00' = không xác định -> NULL,
           -- mã sai dạng -> '??' (có khai báo nhưng không tra được, khác với để trống)
           CASE WHEN TRIM(v.MA_TINH) IS NULL OR TRIM(v.MA_TINH) IN ('00TTT', '000', '00', '0') THEN NULL
                WHEN REGEXP_LIKE(TRIM(v.MA_TINH), '^[0-9]{2}TTT$') THEN SUBSTR(TRIM(v.MA_TINH), 1, 2)
                WHEN REGEXP_LIKE(TRIM(v.MA_TINH), '^0[0-9]{2}$')   THEN SUBSTR(TRIM(v.MA_TINH), 2, 2)
                WHEN REGEXP_LIKE(TRIM(v.MA_TINH), '^[0-9]{1,2}$')  THEN LPAD(TRIM(v.MA_TINH), 2, '0')
                ELSE '??' END AS K_TINH,
           CASE WHEN TRIM(v.MA_TINH_LH) IS NULL OR TRIM(v.MA_TINH_LH) IN ('00TTT', '000', '00', '0') THEN NULL
                WHEN REGEXP_LIKE(TRIM(v.MA_TINH_LH), '^[0-9]{2}TTT$') THEN SUBSTR(TRIM(v.MA_TINH_LH), 1, 2)
                WHEN REGEXP_LIKE(TRIM(v.MA_TINH_LH), '^0[0-9]{2}$')   THEN SUBSTR(TRIM(v.MA_TINH_LH), 2, 2)
                WHEN REGEXP_LIKE(TRIM(v.MA_TINH_LH), '^[0-9]{1,2}$')  THEN LPAD(TRIM(v.MA_TINH_LH), 2, '0')
                ELSE '??' END AS K_TINH_LH,
           CASE WHEN TRIM(v.MA_TINH_KS) IS NULL OR TRIM(v.MA_TINH_KS) IN ('00TTT', '000', '00', '0') THEN NULL
                WHEN REGEXP_LIKE(TRIM(v.MA_TINH_KS), '^[0-9]{2}TTT$') THEN SUBSTR(TRIM(v.MA_TINH_KS), 1, 2)
                WHEN REGEXP_LIKE(TRIM(v.MA_TINH_KS), '^0[0-9]{2}$')   THEN SUBSTR(TRIM(v.MA_TINH_KS), 2, 2)
                WHEN REGEXP_LIKE(TRIM(v.MA_TINH_KS), '^[0-9]{1,2}$')  THEN LPAD(TRIM(v.MA_TINH_KS), 2, '0')
                ELSE '??' END AS K_TINH_KS
    FROM   DHUB.V_C360_NHANKHAU_HOP_LE v
),
-- Bước 2: tra Map / danh mục và tính giá trị chuẩn
b2 AS (
    SELECT b.*,
           -- Địa chỉ: có tỉnh theo xã thì lấy theo xã, không thì theo tỉnh khai báo
           x1.MA_XA                    AS XA_CHUAN,
           x2.MA_XA                    AS XA_LH_CHUAN,
           x3.MA_XA                    AS XA_KS_CHUAN,
           NVL(x1.MA_TINH, t1.MA_TINH) AS TINH_CHUAN,
           NVL(x2.MA_TINH, t2.MA_TINH) AS TINH_LH_CHUAN,
           NVL(x3.MA_TINH, t3.MA_TINH) AS TINH_KS_CHUAN,
           x1.NGUON_MAP AS NM1, x2.NGUON_MAP AS NM2, x3.NGUON_MAP AS NM3,
           -- lệch: có khai báo tỉnh và tỉnh đó (sau khi map) khác tỉnh theo xã,
           -- tỉnh khai báo không tồn tại (99TTT) cũng tính là khác
           CASE WHEN (b.K_TINH    IS NOT NULL AND x1.MA_TINH <> NVL(t1.MA_TINH, '?'))
                  OR (b.K_TINH_LH IS NOT NULL AND x2.MA_TINH <> NVL(t2.MA_TINH, '?'))
                  OR (b.K_TINH_KS IS NOT NULL AND x3.MA_TINH <> NVL(t3.MA_TINH, '?'))
                THEN 1 END AS LECH,
           -- Ngày sinh: Đề Phần 2 mục 3 chỉ nói "năm sinh ngoài khoảng hợp lý" (ví dụ sai ở Đề Phần 1 mục 1: 17500101),
           -- giả định khoảng hợp lý là từ năm 1900 đến hôm nay (SYSDATE, giờ Việt Nam)
           CASE WHEN SUBSTR(b.NS, 1, 4) NOT BETWEEN '1900' AND TO_CHAR(SYSDATE, 'YYYY') THEN NULL
                WHEN REGEXP_LIKE(b.NS, '^[0-9]{4}(0000)?$')                THEN SUBSTR(b.NS, 1, 4)
                WHEN REGEXP_LIKE(b.NS, '^[0-9]{4}(0[1-9]|1[0-2])(00)?$')
                     AND SUBSTR(b.NS, 1, 6) <= TO_CHAR(SYSDATE, 'YYYYMM')  THEN SUBSTR(b.NS, 1, 6)
                WHEN REGEXP_LIKE(b.NS, '^[0-9]{8}$')
                     AND VALIDATE_CONVERSION(b.NS AS DATE, 'YYYYMMDD') = 1
                     AND b.NS <= TO_CHAR(SYSDATE, 'YYYYMMDD')              THEN b.NS
           END AS NS_CHUAN,
           -- Số định danh: SO_CCCD trước, không hợp lệ thì xét SO_CMTND. Hợp lệ = 12 số theo cấu trúc CCCD:
           -- 3 số đầu là mã nơi đăng ký khai sinh (tỉnh, hoặc nước nếu khai sinh ở nước ngoài; không có 000),
           -- số thứ 4 là thế kỷ + giới tính (0-3: sinh 1900-2099); 12 số giống hệt nhau là số điền cho có
           CASE WHEN REGEXP_LIKE(b.CCCD,  '^[0-9]{3}[0-3][0-9]{8}$')
                     AND NOT REGEXP_LIKE(b.CCCD,  '^000|^([0-9])\1{11}$') THEN b.CCCD
                WHEN REGEXP_LIKE(b.CMTND, '^[0-9]{3}[0-3][0-9]{8}$')
                     AND NOT REGEXP_LIKE(b.CMTND, '^000|^([0-9])\1{11}$') THEN b.CMTND
           END AS SDD_CHUAN,
           -- Số điện thoại: đưa về dạng bắt đầu bằng 0 (kiểm đầu số ở b3)
           CASE WHEN REGEXP_LIKE(b.SDT, '^840[0-9]{9,10}$')      THEN SUBSTR(b.SDT, 3)
                WHEN REGEXP_LIKE(b.SDT, '^84[1-9][0-9]{8,9}$')   THEN '0' || SUBSTR(b.SDT, 3)
                WHEN REGEXP_LIKE(b.SDT, '^[1-9][0-9]{8}$')       THEN '0' || b.SDT
                ELSE b.SDT
           END AS SDT_0,
           -- Dân tộc, quốc tịch
           d.MA                AS DT_MA,
           d.TEN               AS DT_TEN,
           NVL(qm.MA,  qi.MA)  AS QT_MA,
           NVL(qm.TEN, qi.TEN) AS QT_TEN
    FROM   b1 b
    LEFT   JOIN DHUB.C360_MAP_DBHC_XA   x1 ON x1.MA_XA_GOC   = b.K_XA
    LEFT   JOIN DHUB.C360_MAP_DBHC_XA   x2 ON x2.MA_XA_GOC   = b.K_XA_LH
    LEFT   JOIN DHUB.C360_MAP_DBHC_XA   x3 ON x3.MA_XA_GOC   = b.K_XA_KS
    LEFT   JOIN DHUB.C360_MAP_DBHC_TINH t1 ON t1.MA_TINH_GOC = b.K_TINH
    LEFT   JOIN DHUB.C360_MAP_DBHC_TINH t2 ON t2.MA_TINH_GOC = b.K_TINH_LH
    LEFT   JOIN DHUB.C360_MAP_DBHC_TINH t3 ON t3.MA_TINH_GOC = b.K_TINH_KS
    -- dân tộc: join theo ID, không theo MA vì 1 MA có thể có nhiều dòng theo thời gian hiệu lực (Đề mục 2.2)
    LEFT   JOIN DHUB.MIR_VSS_DM_DANTOC    d  ON d.ID = b.DM_DAN_TOC_ID
    -- quốc tịch: nguồn lưu mã 'VN' hoặc ID '233'. MA không có ràng buộc duy nhất (Đề mục 2.3), MA trùng
    -- sẽ nhân đôi dòng (Full Load lỗi ORA-00001, Near Real-time lỗi ORA-30926 lặp lại, Queue kẹt)
    -- -> chỉ map MA xuất hiện 1 lần; MA trùng không biết dòng nào đúng thì coi như không map
    LEFT   JOIN (SELECT MA, MAX(TEN) AS TEN FROM DHUB.MIR_VSS_DM_QUOC_TICH
                 GROUP BY MA HAVING COUNT(*) = 1)  qm ON qm.MA = b.QUOC_TICH
    LEFT   JOIN DHUB.MIR_VSS_DM_QUOC_TICH qi ON TO_CHAR(qi.ID) = b.QUOC_TICH
),
b3 AS (
    -- 10 số (đầu 02-09) hoặc 11 số (đầu 01-08: di động đầu 01x cũ, máy bàn); '0000000000' không qua được
    SELECT b.*,
           CASE WHEN REGEXP_LIKE(b.SDT_0, '^0([2-9][0-9]{8}|[1-8][0-9]{9})$') THEN b.SDT_0 END AS SDT_CHUAN
    FROM   b2 b
)
-- Bước 3: xuất đúng cột của bảng 06 và nối cờ
SELECT MA_CD, MA_CD_OLD, MA_HO_GD, ID,
       HO_TEN,
       -- không dấu: đổi đ/Đ -> d/D (chữ này không tách dấu được), DECOMPOSE tách chữ và dấu,
       -- TRANSLATE bỏ 8 dấu: huyền, sắc, ngã, hỏi, nặng, mũ, trăng (ă), móc (ơ, ư)
       CAST(UPPER(TO_CHAR(TRANSLATE(
                DECOMPOSE(TRANSLATE(HO_TEN, UNISTR('\0111\0110'), 'dD')),
                'a' || UNISTR('\0300\0301\0303\0309\0323\0302\0306\031B'), 'a')))
            AS VARCHAR2(250 BYTE)) AS HO_TEN_KHONG_DAU,
       GIOI_TINH, IS_ALIVE,
       NS_CHUAN      AS NGAY_SINH,
       NGAY_SINH     AS NGAY_SINH_GOC,
       SDD_CHUAN     AS SO_DINH_DANH,
       SO_CMTND      AS SO_CMTND_GOC,
       SDT_CHUAN     AS SO_DIEN_THOAI,
       DT_MA         AS MA_DAN_TOC,
       DT_TEN        AS TEN_DAN_TOC,
       QT_MA         AS MA_QUOC_TICH,
       QT_TEN        AS TEN_QUOC_TICH,
       TINH_CHUAN    AS MA_TINH,
       XA_CHUAN      AS MA_XA,
       MA_TINH       AS MA_TINH_GOC,
       MA_XA         AS MA_XA_GOC,
       TINH_LH_CHUAN AS MA_TINH_LH,
       XA_LH_CHUAN   AS MA_XA_LH,
       MA_TINH_LH    AS MA_TINH_LH_GOC,
       MA_XA_LH      AS MA_XA_LH_GOC,
       TINH_KS_CHUAN AS MA_TINH_KS,
       XA_KS_CHUAN   AS MA_XA_KS,
       MA_TINH_KS    AS MA_TINH_KS_GOC,
       MA_XA_KS      AS MA_XA_KS_GOC,
       RTRIM(
           CASE WHEN (TRIM(MA_TINH) IS NOT NULL AND TINH_CHUAN    IS NULL)
                  OR (TRIM(MA_TINH_LH) IS NOT NULL AND TINH_LH_CHUAN IS NULL)
                  OR (TRIM(MA_TINH_KS) IS NOT NULL AND TINH_KS_CHUAN IS NULL)
                THEN 'TINH_KHONG_MAP;' END
        || CASE WHEN (TRIM(MA_XA) IS NOT NULL AND NM1 IS NULL)
                  OR (TRIM(MA_XA_LH) IS NOT NULL AND NM2 IS NULL)
                  OR (TRIM(MA_XA_KS) IS NOT NULL AND NM3 IS NULL)
                THEN 'XA_KHONG_MAP;' END
        || CASE WHEN 'MO_HO' IN (NM1, NM2, NM3)                      THEN 'XA_MO_HO;' END
        || CASE WHEN LECH = 1                                        THEN 'TINH_LECH_XA;' END
        || CASE WHEN NS IS NOT NULL AND NS_CHUAN IS NULL             THEN 'NGAY_SINH_LOI;' END
        || CASE WHEN SDT IS NOT NULL AND SDT_CHUAN IS NULL           THEN 'SDT_LOI;' END
        || CASE WHEN SDD_CHUAN IS NULL                               THEN 'KHONG_SO_DINH_DANH;' END
        || CASE WHEN QUOC_TICH IS NOT NULL AND QT_MA IS NULL         THEN 'QUOC_TICH_KHONG_MAP;' END
        || CASE WHEN DM_DAN_TOC_ID IS NOT NULL AND DT_MA IS NULL     THEN 'DAN_TOC_KHONG_MAP;' END
       , ';') AS DQ_FLAGS
FROM   b3;

SHOW ERRORS VIEW DHUB.V_C360_CHUAN_HOA

EXIT;
