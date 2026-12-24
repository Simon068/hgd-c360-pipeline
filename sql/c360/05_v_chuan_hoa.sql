-- View chuan hoa C360 + danh co DQ_FLAGS (De Phan 2 muc 2-4).
-- Tao / cap nhat bang user DHUB:
--   docker exec -i oracle sqlplus dhub/<DST_PASSWORD>@//localhost:1521/FREEPDB1 @/opt/sql/c360/05_v_chuan_hoa.sql
--
-- Dau vao : V_C360_NHANKHAU_HOP_LE (04: moi MA_CD 1 dong hop le moi nhat), 2 bang Map, dan toc, quoc tich.
-- Dau ra  : moi MA_CD 1 dong, dung ten va thu tu cot cua C360_THONG_TIN_CA_NHAN, tru SYNC_DATE (job nap ghi).
--
-- NGUON LOGIC CHUAN HOA DUY NHAT (De Phan 2 muc 5): Full Load va Near Real-time deu doc view nay.
-- Chi LEFT JOIN theo khoa duy nhat -> khong mat dong, khong nhan doi dong.
-- Khong ra gia tri chuan -> de NULL + gan co, KHONG day gia tri goc sang cot chuan.
--
-- Ma co (ten theo De Phan 3 muc 2; 2 co cuoi De Phan 2 muc 4 yeu cau, ten dat theo cung mau *_KHONG_MAP):
--   TINH_KHONG_MAP, XA_KHONG_MAP, XA_MO_HO, TINH_LECH_XA : co o BAT KY nhom dia chi nao trong 3 nhom
--   NGAY_SINH_LOI, SDT_LOI, KHONG_SO_DINH_DANH, QUOC_TICH_KHONG_MAP, DAN_TOC_KHONG_MAP

CREATE OR REPLACE VIEW DHUB.V_C360_CHUAN_HOA AS
WITH
-- Buoc 1: dua gia tri nguon ve dang tra cuu duoc
b1 AS (
    SELECT v.MA_CD, v.MA_CD_OLD, v.MA_HO_GD, v.ID, v.GIOI_TINH, v.IS_ALIVE,
           v.NGAY_SINH, v.SO_CMTND, v.DM_DAN_TOC_ID,
           v.MA_TINH, v.MA_XA, v.MA_TINH_LH, v.MA_XA_LH, v.MA_TINH_KS, v.MA_XA_KS,
           TRIM(v.QUOC_TICH)                                 AS QUOC_TICH,
           TRIM(v.SO_CCCD)                                   AS CCCD,
           TRIM(v.SO_CMTND)                                  AS CMTND,
           TO_CHAR(v.NGAY_SINH)                              AS NS,
           TRIM(REGEXP_REPLACE(v.HO_TEN, '[[:space:]]+', ' ')) AS HO_TEN,
           REGEXP_REPLACE(v.PHONE_NUMBER, '[[:space:]]', '') AS SDT,
           -- khoa xa 5 so: bu so 0 bi mat ('4' -> '00004'). Kiem tra dang truoc vi LPAD CAT chuoi dai hon 5
           CASE WHEN REGEXP_LIKE(v.MA_XA,    '^[0-9]{1,5}$') THEN LPAD(v.MA_XA,    5, '0') END AS K_XA,
           CASE WHEN REGEXP_LIKE(v.MA_XA_LH, '^[0-9]{1,5}$') THEN LPAD(v.MA_XA_LH, 5, '0') END AS K_XA_LH,
           CASE WHEN REGEXP_LIKE(v.MA_XA_KS, '^[0-9]{1,5}$') THEN LPAD(v.MA_XA_KS, 5, '0') END AS K_XA_KS,
           -- khoa tinh 2 so: '01TTT' / '001' / '01' / '1' -> '01'. '00' = khong xac dinh -> NULL.
           -- Ma sai dang -> '??' (co khai bao nhung khong tra duoc, khac voi de trong)
           CASE WHEN v.MA_TINH IS NULL OR v.MA_TINH IN ('00TTT', '000', '00', '0') THEN NULL
                WHEN REGEXP_LIKE(v.MA_TINH, '^[0-9]{2}TTT$') THEN SUBSTR(v.MA_TINH, 1, 2)
                WHEN REGEXP_LIKE(v.MA_TINH, '^0[0-9]{2}$')   THEN SUBSTR(v.MA_TINH, 2, 2)
                WHEN REGEXP_LIKE(v.MA_TINH, '^[0-9]{1,2}$')  THEN LPAD(v.MA_TINH, 2, '0')
                ELSE '??' END AS K_TINH,
           CASE WHEN v.MA_TINH_LH IS NULL OR v.MA_TINH_LH IN ('00TTT', '000', '00', '0') THEN NULL
                WHEN REGEXP_LIKE(v.MA_TINH_LH, '^[0-9]{2}TTT$') THEN SUBSTR(v.MA_TINH_LH, 1, 2)
                WHEN REGEXP_LIKE(v.MA_TINH_LH, '^0[0-9]{2}$')   THEN SUBSTR(v.MA_TINH_LH, 2, 2)
                WHEN REGEXP_LIKE(v.MA_TINH_LH, '^[0-9]{1,2}$')  THEN LPAD(v.MA_TINH_LH, 2, '0')
                ELSE '??' END AS K_TINH_LH,
           CASE WHEN v.MA_TINH_KS IS NULL OR v.MA_TINH_KS IN ('00TTT', '000', '00', '0') THEN NULL
                WHEN REGEXP_LIKE(v.MA_TINH_KS, '^[0-9]{2}TTT$') THEN SUBSTR(v.MA_TINH_KS, 1, 2)
                WHEN REGEXP_LIKE(v.MA_TINH_KS, '^0[0-9]{2}$')   THEN SUBSTR(v.MA_TINH_KS, 2, 2)
                WHEN REGEXP_LIKE(v.MA_TINH_KS, '^[0-9]{1,2}$')  THEN LPAD(v.MA_TINH_KS, 2, '0')
                ELSE '??' END AS K_TINH_KS
    FROM   DHUB.V_C360_NHANKHAU_HOP_LE v
),
-- Buoc 2: tra Map / danh muc va tinh gia tri chuan
b2 AS (
    SELECT b.*,
           -- ===== Dia chi: co tinh theo xa thi lay theo xa, khong thi theo tinh khai bao =====
           x1.MA_XA                    AS XA_CHUAN,
           x2.MA_XA                    AS XA_LH_CHUAN,
           x3.MA_XA                    AS XA_KS_CHUAN,
           NVL(x1.MA_TINH, t1.MA_TINH) AS TINH_CHUAN,
           NVL(x2.MA_TINH, t2.MA_TINH) AS TINH_LH_CHUAN,
           NVL(x3.MA_TINH, t3.MA_TINH) AS TINH_KS_CHUAN,
           x1.NGUON_MAP AS NM1, x2.NGUON_MAP AS NM2, x3.NGUON_MAP AS NM3,
           -- lech: co khai bao tinh, va tinh do (SAU KHI map) khac tinh theo xa.
           -- Tinh khai bao khong ton tai (99TTT) cung la khac.
           CASE WHEN (b.K_TINH    IS NOT NULL AND x1.MA_TINH <> NVL(t1.MA_TINH, '?'))
                  OR (b.K_TINH_LH IS NOT NULL AND x2.MA_TINH <> NVL(t2.MA_TINH, '?'))
                  OR (b.K_TINH_KS IS NOT NULL AND x3.MA_TINH <> NVL(t3.MA_TINH, '?'))
                THEN 1 END AS LECH,
           -- ===== Ngay sinh: tu nam 1900, khong sau hom nay (SYSDATE, gio Viet Nam) (QA #1) =====
           CASE WHEN SUBSTR(b.NS, 1, 4) NOT BETWEEN '1900' AND TO_CHAR(SYSDATE, 'YYYY') THEN NULL
                WHEN REGEXP_LIKE(b.NS, '^[0-9]{4}(0000)?$')                THEN SUBSTR(b.NS, 1, 4)
                WHEN REGEXP_LIKE(b.NS, '^[0-9]{4}(0[1-9]|1[0-2])(00)?$')
                     AND SUBSTR(b.NS, 1, 6) <= TO_CHAR(SYSDATE, 'YYYYMM')  THEN SUBSTR(b.NS, 1, 6)
                WHEN REGEXP_LIKE(b.NS, '^[0-9]{8}$')
                     AND VALIDATE_CONVERSION(b.NS AS DATE, 'YYYYMMDD') = 1
                     AND b.NS <= TO_CHAR(SYSDATE, 'YYYYMMDD')              THEN b.NS
           END AS NS_CHUAN,
           -- ===== So dinh danh: SO_CCCD truoc, khong du 12 so thi xet SO_CMTND =====
           CASE WHEN REGEXP_LIKE(b.CCCD,  '^[0-9]{12}$') THEN b.CCCD
                WHEN REGEXP_LIKE(b.CMTND, '^[0-9]{12}$') THEN b.CMTND
           END AS SDD_CHUAN,
           -- ===== So dien thoai =====
           CASE WHEN REGEXP_LIKE(b.SDT, '^0[0-9]{9,10}$')        THEN b.SDT
                WHEN REGEXP_LIKE(b.SDT, '^840[0-9]{9,10}$')      THEN SUBSTR(b.SDT, 3)
                WHEN REGEXP_LIKE(b.SDT, '^84[1-9][0-9]{8,9}$')   THEN '0' || SUBSTR(b.SDT, 3)
                WHEN REGEXP_LIKE(b.SDT, '^[1-9][0-9]{8}$')       THEN '0' || b.SDT
           END AS SDT_CHUAN,
           -- ===== Dan toc, quoc tich =====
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
    -- dan toc: join theo ID, khong theo MA vi 1 MA co nhieu dong lich su
    LEFT   JOIN DHUB.MIR_VSS_DM_DANTOC    d  ON d.ID = b.DM_DAN_TOC_ID
    -- quoc tich: nguon luu ma 'VN' hoac ID '233'
    LEFT   JOIN DHUB.MIR_VSS_DM_QUOC_TICH qm ON qm.MA = b.QUOC_TICH
    LEFT   JOIN DHUB.MIR_VSS_DM_QUOC_TICH qi ON TO_CHAR(qi.ID) = b.QUOC_TICH
)
-- Buoc 3: xuat dung cot cua bang 06 va noi co
SELECT MA_CD, MA_CD_OLD, MA_HO_GD, ID,
       HO_TEN,
       -- khong dau: doi d gach ngang -> d (chu nay khong tach dau duoc), DECOMPOSE tach chu va dau,
       -- TRANSLATE bo 8 dau: huyen, sac, nga, hoi, nang, mu, trang (a), moc (o, u)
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
           CASE WHEN TINH_CHUAN IS NULL OR TINH_LH_CHUAN IS NULL OR TINH_KS_CHUAN IS NULL
                THEN 'TINH_KHONG_MAP;' END
        || CASE WHEN NM1 IS NULL OR NM2 IS NULL OR NM3 IS NULL       THEN 'XA_KHONG_MAP;' END
        || CASE WHEN 'MO_HO' IN (NM1, NM2, NM3)                      THEN 'XA_MO_HO;' END
        || CASE WHEN LECH = 1                                        THEN 'TINH_LECH_XA;' END
        || CASE WHEN NS_CHUAN  IS NULL                               THEN 'NGAY_SINH_LOI;' END
        || CASE WHEN SDT_CHUAN IS NULL                               THEN 'SDT_LOI;' END
        || CASE WHEN SDD_CHUAN IS NULL                               THEN 'KHONG_SO_DINH_DANH;' END
        || CASE WHEN QT_MA     IS NULL                               THEN 'QUOC_TICH_KHONG_MAP;' END
        || CASE WHEN DT_MA     IS NULL                               THEN 'DAN_TOC_KHONG_MAP;' END
       , ';') AS DQ_FLAGS
FROM   b2;

SHOW ERRORS VIEW DHUB.V_C360_CHUAN_HOA

EXIT;
