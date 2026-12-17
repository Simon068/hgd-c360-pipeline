-- Chuan bi Oracle nguon cho CDC (De P1 muc 3, L266-269): bat ARCHIVELOG + supplemental logging muc DB.
-- Chay bang SYSDBA o CDB (xac thuc he dieu hanh trong container, khong can mat khau):
--   docker exec oracle mkdir -p /opt/oracle/oradata/FREE/fra
--   docker exec -i oracle sqlplus / as sysdba @/opt/sql/cdc/01_enable_archivelog.sql
-- DB se SHUTDOWN / STARTUP mot lan. Du lieu tren volume giu nguyen.

-- Noi luu archive log (Debezium LogMiner doc lai thay doi tu day khi redo da bi ghi de)
ALTER SYSTEM SET db_recovery_file_dest_size = 10G SCOPE=BOTH;
ALTER SYSTEM SET db_recovery_file_dest = '/opt/oracle/oradata/FREE/fra' SCOPE=BOTH;

SHUTDOWN IMMEDIATE
STARTUP MOUNT
ALTER DATABASE ARCHIVELOG;
ALTER DATABASE OPEN;
ALTER PLUGGABLE DATABASE ALL OPEN;
ALTER PLUGGABLE DATABASE ALL SAVE STATE;

-- Supplemental logging toi thieu muc DB (bat buoc voi LogMiner).
-- Muc bang (ALL COLUMNS) bat rieng cho bang nguon o 03_table_supplemental_log.sql.
ALTER DATABASE ADD SUPPLEMENTAL LOG DATA;

SELECT log_mode, supplemental_log_data_min FROM v$database;
EXIT
