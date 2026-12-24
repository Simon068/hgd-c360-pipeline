-- 2 bảng Map địa bàn hành chính cho chuẩn hóa địa chỉ C360 (Đề Phần 2 mục 2).
-- Chạy 1 lần bằng user DHUB:
--   docker exec -i -e NLS_LANG=.AL32UTF8 oracle sqlplus dhub/<DST_PASSWORD>@//localhost:1521/FREEPDB1 @/opt/sql/c360/02_map_tables.sql
--
-- MA_DBHC_SN lưu nhiều mã cũ trong 1 ô ('00013;00004;00019'), không JOIN trực tiếp được. Map tách sẵn
-- thành bảng phẳng có PK, nên lúc chuẩn hóa chỉ JOIN theo khóa, không chạy REGEXP trên bảng nhân khẩu lớn.
-- Khóa của Map là mã gốc đã chuẩn độ dài: tỉnh 2 số ('34'), xã 5 số ('00013'). Đưa các dạng mã ở nguồn
-- ('34TTT', '034', '4'...) về dạng khóa là việc của view 05, làm ở một chỗ duy nhất (Đề Phần 2 mục 5),
-- không nhồi mọi biến thể vào Map.
--
-- NGUON_MAP (thứ tự ưu tiên của Đề Phần 2 mục 2):
--   HIEN_HANH = mã đang hiệu lực -> map vào chính nó
--   SAP_NHAP  = mã cũ chỉ thuộc 1 đơn vị mới -> map sang đơn vị mới đó
--   MO_HO     = mã xã cũ thuộc >= 2 xã mới -> MA_XA = NULL; MA_TINH chỉ giữ nếu các xã mới cùng tỉnh
-- Dữ liệu do procedure 03 ghi vào.


-- C360_MAP_DBHC_TINH: mã tỉnh gốc -> mã tỉnh chuẩn 3 số
--   vd '01' -> '001' (HIEN_HANH), '34' -> '033' (SAP_NHAP, Thái Bình cũ gộp vào Hưng Yên)
CREATE TABLE DHUB.C360_MAP_DBHC_TINH (
    MA_TINH_GOC   VARCHAR2(2 BYTE)  NOT NULL,
    MA_TINH       VARCHAR2(3 BYTE),
    NGUON_MAP     VARCHAR2(10 BYTE) NOT NULL,
    CONSTRAINT PK_C360_MAP_DBHC_TINH PRIMARY KEY (MA_TINH_GOC),
    CONSTRAINT CK_C360_MAP_TINH_NGUON CHECK (NGUON_MAP IN ('HIEN_HANH', 'SAP_NHAP', 'MO_HO'))
);

COMMENT ON TABLE  DHUB.C360_MAP_DBHC_TINH             IS 'Map ma tinh goc (2 so) -> ma tinh chuan 3 so';
COMMENT ON COLUMN DHUB.C360_MAP_DBHC_TINH.MA_TINH_GOC IS 'Ma tinh goc 2 so: hien hanh hoac ma cu trong MA_DBHC_SN';
COMMENT ON COLUMN DHUB.C360_MAP_DBHC_TINH.MA_TINH     IS 'Ma tinh chuan 3 so (01 -> 001); NULL neu MO_HO';
COMMENT ON COLUMN DHUB.C360_MAP_DBHC_TINH.NGUON_MAP   IS 'HIEN_HANH / SAP_NHAP / MO_HO';


-- C360_MAP_DBHC_XA: mã xã gốc -> mã xã hiện hành + tỉnh của xã đó
--   vd '00004' -> '00004','001' (HIEN_HANH); '00013' -> '00004','001' (SAP_NHAP);
--      '00006' -> NULL,'001' (MO_HO cùng tỉnh); '11956' -> NULL,NULL (MO_HO khác tỉnh)
--   2 ca MO_HO này do generator thêm vào danh mục thật.
-- MA_TINH dùng cho quy tắc "ưu tiên Tỉnh theo Xã" và cờ TINH_LECH_XA (Đề Phần 2 mục 2).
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
