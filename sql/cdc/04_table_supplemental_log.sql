-- Supplemental logging ALL COLUMNS cho bang nguon (De Phan 1 muc 3).
-- Bang nguon KHONG co Primary Key: neu khong ghi du cot vao redo, ban ghi UPDATE / DELETE trong
-- LogMiner chi co cot bi doi -> Debezium khong biet khoa (MA_CD, MA_HO_GD) cua dong cu
-- -> Sink khong upsert / delete dung dong tren Mirror.
-- Chay bang SYSDBA:
--   docker exec -i oracle sqlplus / as sysdba @/opt/sql/cdc/04_table_supplemental_log.sql

ALTER SESSION SET CONTAINER = FREEPDB1;
ALTER TABLE VSS.VSS_HO_GD_NHANKHAU ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;

SELECT owner, table_name, log_group_type FROM dba_log_groups WHERE owner = 'VSS';
EXIT
