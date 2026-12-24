-- Kiểm tra cấu trúc 4 bảng nguồn sau khi chạy 01_vss_tables.sql (số bảng, số cột, partition, khóa).
-- Chạy bằng user VSS:
--   docker exec -it -e NLS_LANG=.AL32UTF8 oracle sqlplus vss/<SRC_PASSWORD>@//localhost:1521/FREEPDB1 @/opt/sql/source/verify_source.sql

SET PAGESIZE 100
SET LINESIZE 150
COLUMN table_name      FORMAT A25
COLUMN partition_name  FORMAT A15
COLUMN constraint_name FORMAT A25
COLUMN column_name     FORMAT A20
COLUMN nullable        FORMAT A8

PROMPT == 1. So bang cua schema VSS (mong doi: 4)
SELECT COUNT(*) AS so_bang FROM user_tables;

PROMPT == 2. So cot bang VSS_HO_GD_NHANKHAU (mong doi: 111)
SELECT COUNT(*) AS so_cot
FROM user_tab_columns
WHERE table_name = 'VSS_HO_GD_NHANKHAU';

PROMPT == 3. Partition cua bang chinh (mong doi: 1 dong P_DEFAULT)
SELECT table_name, partition_name
FROM user_tab_partitions
WHERE table_name = 'VSS_HO_GD_NHANKHAU';

PROMPT == 4. Bang co khoa chinh (mong doi: VSS_DM_DANTOC, VSS_DM_QUOC_TICH; VSS_DM_DBHC khong co)
SELECT table_name, constraint_name
FROM user_constraints
WHERE constraint_type = 'P'
ORDER BY table_name;

PROMPT == 5. MA_CD co NOT NULL khong (mong doi: N)
SELECT column_name, nullable
FROM user_tab_columns
WHERE table_name = 'VSS_HO_GD_NHANKHAU'
  AND column_name = 'MA_CD';

EXIT;
