-- Supplemental logging ALL COLUMNS cho bảng nguồn (Đề Phần 1 mục 3).
-- Bảng nguồn không có Primary Key: không ghi đủ cột vào redo thì bản ghi UPDATE / DELETE trong LogMiner
-- chỉ có cột bị đổi, Debezium không biết khóa (MA_CD, MA_HO_GD) của dòng cũ, Sink không upsert / delete
-- đúng dòng trên Mirror.
-- Chạy bằng SYSDBA:
--   docker exec -i -e NLS_LANG=.AL32UTF8 oracle sqlplus / as sysdba @/opt/sql/cdc/04_table_supplemental_log.sql

ALTER SESSION SET CONTAINER = FREEPDB1;
ALTER TABLE VSS.VSS_HO_GD_NHANKHAU ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;

SELECT owner, table_name, log_group_type FROM dba_log_groups WHERE owner = 'VSS';
EXIT
