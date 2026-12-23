-- Procedure lam moi 2 bang Map dia ban (De Phan 2 muc 2).
-- Tao / cap nhat procedure bang user DHUB:
--   docker exec -i oracle sqlplus dhub/<DST_PASSWORD>@//localhost:1521/FREEPDB1 @/opt/sql/c360/03_refresh_map.sql
-- Goi lam moi:  EXEC DHUB.C360_REFRESH_MAP
--
-- Doc tu view danh muc dang hieu luc (01_dm_views.sql), ghi vao 2 bang Map (02_map_tables.sql).
--
-- DELETE + INSERT trong CUNG 1 transaction, KHONG TRUNCATE (De Phan 2 muc 2):
--   TRUNCATE la DDL, tu commit ngay -> luong Near Real-time doc song song co the gap bang Map rong.
--   DELETE + INSERT roi COMMIT 1 lan: nho doc nhat quan cua Oracle, phien khac chi thay
--   ban CU (truoc COMMIT) hoac ban MOI (sau COMMIT), khong bao gio thay bang rong.
--
-- Tach MA_DBHC_SN bang REGEXP chi o day, tren vai nghin dong danh muc dang hieu luc, moi lan lam moi.
-- De Phan 2 muc 2 chi cam REGEXP luc JOIN voi bang nhan khau lon.
--
-- Ma tinh chuan 3 so: '01' -> '0' || '01' = '001' (De muc 2.4). Danh muc that luu ma tinh 2 so (QA #3).

CREATE OR REPLACE PROCEDURE DHUB.C360_REFRESH_MAP AS
    v_so_xa NUMBER;
BEGIN
    -- Danh muc tren Mirror dang trong (vd dang nap lai) -> dung, giu Map cu.
    -- Neu khong, Map thanh rong va moi dia chi bi gan co loi.
    SELECT COUNT(*) INTO v_so_xa FROM DHUB.V_C360_DM_XA_HL;
    IF v_so_xa = 0 THEN
        RAISE_APPLICATION_ERROR(-20001, 'Danh muc xa tren Mirror dang trong, giu nguyen Map cu');
    END IF;

    DELETE FROM DHUB.C360_MAP_DBHC_TINH;
    DELETE FROM DHUB.C360_MAP_DBHC_XA;

    -- ================= MAP TINH =================
    -- Ma goc cua tinh = 2 so dau cua MA_DBHC ('33'); MA_DBHC_SN cua tinh la ma 2 so.
    INSERT INTO DHUB.C360_MAP_DBHC_TINH (MA_TINH_GOC, MA_TINH, NGUON_MAP)
    WITH tinh AS (
        SELECT MA_DBHC, MA_DBHC_SN FROM DHUB.V_C360_DM_TINH_HL
    ),
    -- so thu tu 1..50 de tach chuoi: phan tu thu n cua MA_DBHC_SN
    so AS (
        SELECT LEVEL AS n FROM dual CONNECT BY LEVEL <= 50
    ),
    ung_vien AS (
        -- a) ma tinh hien hanh -> chinh no
        SELECT SUBSTR(t.MA_DBHC, 1, 2) AS MA_GOC, t.MA_DBHC AS TINH_MOI
        FROM   tinh t
        UNION
        -- b) tung ma cu trong MA_DBHC_SN -> tinh dang chua no
        SELECT TRIM(REGEXP_SUBSTR(t.MA_DBHC_SN, '[^;]+', 1, s.n)), t.MA_DBHC
        FROM   tinh t
        JOIN   so s ON s.n <= REGEXP_COUNT(t.MA_DBHC_SN, '[^;]+')
    ),
    tong_hop AS (
        SELECT MA_GOC,
               -- ma goc co phai la 1 tinh dang hieu luc khong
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

    -- ================= MAP XA =================
    INSERT INTO DHUB.C360_MAP_DBHC_XA (MA_XA_GOC, MA_XA, MA_TINH, NGUON_MAP)
    WITH xa AS (
        SELECT MA_DBHC, MA_CHA, MA_DBHC_SN FROM DHUB.V_C360_DM_XA_HL
    ),
    so AS (
        SELECT LEVEL AS n FROM dual CONNECT BY LEVEL <= 50
    ),
    ung_vien AS (
        -- a) ma xa hien hanh -> chinh no
        SELECT x.MA_DBHC AS MA_GOC, x.MA_DBHC AS XA_MOI, x.MA_CHA AS TINH_MOI
        FROM   xa x
        UNION
        -- b) tung ma xa cu trong MA_DBHC_SN -> xa dang chua no (va tinh cua xa do)
        SELECT TRIM(REGEXP_SUBSTR(x.MA_DBHC_SN, '[^;]+', 1, s.n)), x.MA_DBHC, x.MA_CHA
        FROM   xa x
        JOIN   so s ON s.n <= REGEXP_COUNT(x.MA_DBHC_SN, '[^;]+')
    ),
    -- Moi ma goc 1 dong, kem cac so lieu de quyet dinh NGUON_MAP:
    --   LA_HIEN_HANH   = 1 neu ma goc chinh la 1 xa dang hieu luc
    --   TINH_HIEN_HANH = tinh ('01', MA_CHA) cua chinh xa do, neu LA_HIEN_HANH = 1
    --   SO_XA_MOI      = so xa (khac nhau) co chua ma goc
    --   SO_TINH_MOI    = so tinh (khac nhau) cua cac xa do
    --   XA_MOI / TINH_MOI = 1 xa / 1 tinh dai dien (dung khi chi co dung 1)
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
           -- MA_XA: hien hanh -> chinh no; chi thuoc 1 xa moi -> xa do; MO_HO -> khong tu doan
           CASE
               WHEN LA_HIEN_HANH = 1 THEN MA_GOC
               WHEN SO_XA_MOI = 1    THEN XA_MOI
               ELSE NULL
           END,
           -- MA_TINH: hien hanh lay tinh cua CHINH xa do (khong lay TINH_MOI: ma hien hanh co the
           -- nam them trong SN cua xa khac); con lai chi giu khi tat ca xa moi cung 1 tinh
           -- (SAP_NHAP luon thoa; MO_HO cung tinh thoa; MO_HO khac tinh -> NULL)
           CASE
               WHEN LA_HIEN_HANH = 1 THEN '0' || SUBSTR(TINH_HIEN_HANH, 1, 2)
               WHEN SO_TINH_MOI = 1  THEN '0' || SUBSTR(TINH_MOI, 1, 2)
               ELSE NULL
           END,
           -- NGUON_MAP: thu tu WHEN = thu tu uu tien cua De
           CASE
               WHEN LA_HIEN_HANH = 1 THEN 'HIEN_HANH'
               WHEN SO_XA_MOI = 1    THEN 'SAP_NHAP'
               ELSE 'MO_HO'
           END
    FROM   tong_hop;

    COMMIT;
EXCEPTION
    WHEN OTHERS THEN
        -- loi giua chung -> bo ca DELETE lan INSERT, Map giu nguyen ban cu
        ROLLBACK;
        RAISE;
END C360_REFRESH_MAP;
/

SHOW ERRORS PROCEDURE DHUB.C360_REFRESH_MAP

EXIT;
