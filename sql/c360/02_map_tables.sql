-- 2 bang Map dia ban hanh chinh cho chuan hoa dia chi C360 (De Phan 2 muc 2).
-- Chay 1 lan bang user DHUB:
--   docker exec -i oracle sqlplus dhub/<DST_PASSWORD>@//localhost:1521/FREEPDB1 @/opt/sql/c360/02_map_tables.sql
--
-- Vi sao can bang Map: MA_DBHC_SN luu nhieu ma cu trong 1 o ('00013;00004;00019'), khong JOIN
-- truc tiep duoc. Tach san ra bang phang co PK -> luc chuan hoa chi can JOIN theo khoa (tra index),
-- khong REGEXP tren bang nhan khau lon (De Phan 2 muc 2).
--
-- Khoa cua Map = ma GOC da chuan do dai: tinh 2 so ('34'), xa 5 so ('00013').
-- Dua cac dang ma o nguon ('34TTT', '034', '4'...) ve dang khoa la viec cua buoc chuan hoa,
-- lam o 1 cho duy nhat (De Phan 2 muc 5), khong nhoi moi bien the vao Map.
--
-- NGUON_MAP (thu tu uu tien, De Phan 2 muc 2):
--   HIEN_HANH = ma dang hieu luc -> map vao chinh no
--   SAP_NHAP  = ma cu chi thuoc 1 don vi moi -> map sang don vi moi do
--   MO_HO     = ma xa cu thuoc >= 2 xa moi -> MA_XA = NULL; MA_TINH chi giu neu cac xa moi cung tinh
--
-- Du lieu do Procedure lam moi (03_refresh_map.sql) ghi vao: DELETE + INSERT trong 1 transaction.


-- C360_MAP_DBHC_TINH: ma tinh goc -> ma tinh chuan 3 so
--   vd '01' -> '001' (HIEN_HANH), '34' -> '033' (SAP_NHAP, Thai Binh cu gop vao Hung Yen)
CREATE TABLE DHUB.C360_MAP_DBHC_TINH (
    MA_TINH_GOC   VARCHAR2(2 BYTE)  NOT NULL,
    MA_TINH       VARCHAR2(3 BYTE),
    NGUON_MAP     VARCHAR2(10 BYTE) NOT NULL,
    CONSTRAINT PK_C360_MAP_DBHC_TINH PRIMARY KEY (MA_TINH_GOC),
    CONSTRAINT CK_C360_MAP_TINH_NGUON CHECK (NGUON_MAP IN ('HIEN_HANH', 'SAP_NHAP', 'MO_HO'))
);

COMMENT ON TABLE  DHUB.C360_MAP_DBHC_TINH             IS 'Map ma tinh goc (2 so) -> ma tinh chuan 3 so';
COMMENT ON COLUMN DHUB.C360_MAP_DBHC_TINH.MA_TINH_GOC IS 'Ma tinh goc 2 so: hien hanh hoac ma cu trong MA_DBHC_SN';
COMMENT ON COLUMN DHUB.C360_MAP_DBHC_TINH.MA_TINH     IS 'Ma tinh chuan 3 so (01TTT -> 001); NULL neu MO_HO';
COMMENT ON COLUMN DHUB.C360_MAP_DBHC_TINH.NGUON_MAP   IS 'HIEN_HANH / SAP_NHAP / MO_HO';


-- C360_MAP_DBHC_XA: ma xa goc -> ma xa hien hanh + tinh cua xa do
--   vd '00004' -> '00004','001' (HIEN_HANH); '00013' -> '00004','001' (SAP_NHAP);
--      '00006' -> NULL,'001' (MO_HO cung tinh); '11956' -> NULL,NULL (MO_HO khac tinh)
--   (2 ca MO_HO do generator them vao danh muc that, QA #4)
-- MA_TINH o day dung cho quy tac "uu tien Tinh theo Xa" va co TINH_LECH_XA (De Phan 2 muc 2).
CREATE TABLE DHUB.C360_MAP_DBHC_XA (
    MA_XA_GOC     VARCHAR2(5 BYTE)  NOT NULL,
    MA_XA         VARCHAR2(5 BYTE),
    MA_TINH       VARCHAR2(3 BYTE),
    NGUON_MAP     VARCHAR2(10 BYTE) NOT NULL,
    CONSTRAINT PK_C360_MAP_DBHC_XA PRIMARY KEY (MA_XA_GOC),
    CONSTRAINT CK_C360_MAP_XA_NGUON CHECK (NGUON_MAP IN ('HIEN_HANH', 'SAP_NHAP', 'MO_HO'))
);

COMMENT ON TABLE  DHUB.C360_MAP_DBHC_XA             IS 'Map ma xa goc (5 so) -> ma xa hien hanh va ma tinh chuan';
COMMENT ON COLUMN DHUB.C360_MAP_DBHC_XA.MA_XA_GOC   IS 'Ma xa goc 5 so: hien hanh hoac ma cu trong MA_DBHC_SN';
COMMENT ON COLUMN DHUB.C360_MAP_DBHC_XA.MA_XA       IS 'Ma xa hien hanh; NULL neu MO_HO (khong tu doan)';
COMMENT ON COLUMN DHUB.C360_MAP_DBHC_XA.MA_TINH     IS 'Ma tinh chuan 3 so cua xa; MO_HO thi chi co khi cac xa moi cung tinh';
COMMENT ON COLUMN DHUB.C360_MAP_DBHC_XA.NGUON_MAP   IS 'HIEN_HANH / SAP_NHAP / MO_HO';

EXIT;
