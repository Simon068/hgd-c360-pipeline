-- Procedure làm mới 2 bảng Map địa bàn (Đề Phần 2 mục 2).
-- Tạo / cập nhật bằng user DHUB:
--   docker exec -i -e NLS_LANG=.AL32UTF8 oracle sqlplus dhub/<DST_PASSWORD>@//localhost:1521/FREEPDB1 @/opt/sql/c360/03_refresh_map.sql
-- Gọi: EXEC DHUB.C360_REFRESH_MAP
--
-- Đọc view danh mục đang hiệu lực (01), ghi vào 2 bảng Map (02).
-- DELETE + INSERT rồi COMMIT một lần, không TRUNCATE (Đề Phần 2 mục 2): TRUNCATE là DDL, tự commit
-- ngay, luồng Near Real-time đọc song song có thể gặp Map rỗng. Với DELETE + INSERT, phiên khác chỉ
-- thấy bản cũ (trước COMMIT) hoặc bản mới (sau COMMIT).
-- REGEXP tách MA_DBHC_SN chỉ chạy ở đây, trên vài nghìn dòng danh mục; Đề chỉ cấm REGEXP lúc JOIN
-- với bảng nhân khẩu lớn.
-- Mã tỉnh chuẩn 3 số: '01' -> '0' || '01' = '001' (Đề mục 2.4); danh mục thật lưu mã tỉnh 2 số.

CREATE OR REPLACE PROCEDURE DHUB.C360_REFRESH_MAP AS
    v_so_xa NUMBER;
BEGIN
    -- Danh mục trên Mirror đang trống (vd đang nạp lại) thì dừng, giữ Map cũ,
    -- nếu không, Map rỗng và mọi địa chỉ bị gắn cờ lỗi.
    SELECT COUNT(*) INTO v_so_xa FROM DHUB.V_C360_DM_XA_HL;
    IF v_so_xa = 0 THEN
        RAISE_APPLICATION_ERROR(-20001, 'Danh muc xa tren Mirror dang trong, giu nguyen Map cu');
    END IF;

    DELETE FROM DHUB.C360_MAP_DBHC_TINH;
    DELETE FROM DHUB.C360_MAP_DBHC_XA;

    -- Map tỉnh: mã gốc = 2 số đầu của MA_DBHC ('33'); MA_DBHC_SN của tỉnh là mã 2 số.
    INSERT INTO DHUB.C360_MAP_DBHC_TINH (MA_TINH_GOC, MA_TINH, NGUON_MAP)
    WITH tinh AS (
        SELECT MA_DBHC, MA_DBHC_SN FROM DHUB.V_C360_DM_TINH_HL
    ),
    -- số thứ tự 1..50 để lấy phần tử thứ n của MA_DBHC_SN
    so AS (
        SELECT LEVEL AS n FROM dual CONNECT BY LEVEL <= 50
    ),
    ung_vien AS (
        -- a) mã tỉnh hiện hành -> chính nó
        SELECT SUBSTR(t.MA_DBHC, 1, 2) AS MA_GOC, t.MA_DBHC AS TINH_MOI
        FROM   tinh t
        UNION
        -- b) từng mã cũ trong MA_DBHC_SN -> tỉnh đang chứa nó
        SELECT TRIM(REGEXP_SUBSTR(t.MA_DBHC_SN, '[^;]+', 1, s.n)), t.MA_DBHC
        FROM   tinh t
        JOIN   so s ON s.n <= REGEXP_COUNT(t.MA_DBHC_SN, '[^;]+')
    ),
    tong_hop AS (
        SELECT MA_GOC,
               -- mã gốc có phải là 1 tỉnh đang hiệu lực không
               MAX(CASE WHEN MA_GOC = SUBSTR(TINH_MOI, 1, 2) THEN 1 ELSE 0 END) AS LA_HIEN_HANH,
               COUNT(DISTINCT TINH_MOI) AS SO_TINH_MOI,
               MIN(TINH_MOI)            AS TINH_MOI
        FROM   ung_vien
        WHERE  MA_GOC IS NOT NULL
        GROUP  BY MA_GOC
    )
    SELECT MA_GOC,
           CASE
               WHEN LA_HIEN_HANH = 1 THEN '0' || MA_GOC
               WHEN SO_TINH_MOI = 1  THEN '0' || SUBSTR(TINH_MOI, 1, 2)
               ELSE NULL
           END,
           CASE
               WHEN LA_HIEN_HANH = 1 THEN 'HIEN_HANH'
               WHEN SO_TINH_MOI = 1  THEN 'SAP_NHAP'
               ELSE 'MO_HO'
           END
    FROM   tong_hop;

    -- Map xã
    INSERT INTO DHUB.C360_MAP_DBHC_XA (MA_XA_GOC, MA_XA, MA_TINH, NGUON_MAP)
    WITH xa AS (
        SELECT MA_DBHC, MA_CHA, MA_DBHC_SN FROM DHUB.V_C360_DM_XA_HL
    ),
    so AS (
        SELECT LEVEL AS n FROM dual CONNECT BY LEVEL <= 50
    ),
    ung_vien AS (
        -- a) mã xã hiện hành -> chính nó
        SELECT x.MA_DBHC AS MA_GOC, x.MA_DBHC AS XA_MOI, x.MA_CHA AS TINH_MOI
        FROM   xa x
        UNION
        -- b) từng mã xã cũ trong MA_DBHC_SN -> xã đang chứa nó (và tỉnh của xã đó)
        SELECT TRIM(REGEXP_SUBSTR(x.MA_DBHC_SN, '[^;]+', 1, s.n)), x.MA_DBHC, x.MA_CHA
        FROM   xa x
        JOIN   so s ON s.n <= REGEXP_COUNT(x.MA_DBHC_SN, '[^;]+')
    ),
    -- Mỗi mã gốc 1 dòng:
    --   LA_HIEN_HANH   = 1 nếu mã gốc chính là 1 xã đang hiệu lực
    --   TINH_HIEN_HANH = tỉnh (MA_CHA) của chính xã đó, nếu LA_HIEN_HANH = 1
    --   XA_MOI / TINH_MOI = 1 xã / 1 tỉnh đại diện (chỉ dùng khi có đúng 1)
    tong_hop AS (
        SELECT MA_GOC,
               MAX(CASE WHEN MA_GOC = XA_MOI THEN 1 ELSE 0 END)   AS LA_HIEN_HANH,
               MAX(CASE WHEN MA_GOC = XA_MOI THEN TINH_MOI END)   AS TINH_HIEN_HANH,
               COUNT(DISTINCT XA_MOI)                            AS SO_XA_MOI,
               COUNT(DISTINCT TINH_MOI)                          AS SO_TINH_MOI,
               MIN(XA_MOI)                                       AS XA_MOI,
               MIN(TINH_MOI)                                     AS TINH_MOI
        FROM   ung_vien
        WHERE  MA_GOC IS NOT NULL
        GROUP  BY MA_GOC
    )
    SELECT MA_GOC,
           -- MA_XA: hiện hành -> chính nó; chỉ thuộc 1 xã mới -> xã đó; MO_HO -> không tự đoán
           CASE
               WHEN LA_HIEN_HANH = 1 THEN MA_GOC
               WHEN SO_XA_MOI = 1    THEN XA_MOI
               ELSE NULL
           END,
           -- MA_TINH: hiện hành lấy tỉnh của chính xã đó (mã hiện hành có thể nằm thêm trong SN của
           -- xã khác); còn lại chỉ giữ khi mọi xã mới cùng 1 tỉnh (MO_HO khác tỉnh -> NULL)
           CASE
               WHEN LA_HIEN_HANH = 1 THEN '0' || SUBSTR(TINH_HIEN_HANH, 1, 2)
               WHEN SO_TINH_MOI = 1  THEN '0' || SUBSTR(TINH_MOI, 1, 2)
               ELSE NULL
           END,
           -- NGUON_MAP: thứ tự WHEN = thứ tự ưu tiên của Đề
           CASE
               WHEN LA_HIEN_HANH = 1 THEN 'HIEN_HANH'
               WHEN SO_XA_MOI = 1    THEN 'SAP_NHAP'
               ELSE 'MO_HO'
           END
    FROM   tong_hop;

    COMMIT;
EXCEPTION
    WHEN OTHERS THEN
        ROLLBACK;
        RAISE;
END C360_REFRESH_MAP;
/

SHOW ERRORS PROCEDURE DHUB.C360_REFRESH_MAP

EXIT;
