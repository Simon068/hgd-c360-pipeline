-- User cho Debezium Oracle connector (LogMiner), Đề Phần 1 mục 3.
-- Dùng common user (tiền tố C##), có quyền ở cả CDB$ROOT lẫn FREEPDB1: LogMiner chạy ở CDB$ROOT,
-- còn bảng nguồn nằm trong PDB.
-- Chạy bằng SYSDBA ở CDB, tên user + mật khẩu lấy từ docker/.env (DBZ_USER, DBZ_PASSWORD), không ghi vào file:
--   docker exec -i -e NLS_LANG=.AL32UTF8 oracle sqlplus / as sysdba @/opt/sql/cdc/03_debezium_user.sql <DBZ_USER> <DBZ_PASSWORD>
-- SET VERIFY OFF: sqlplus không in lại câu lệnh sau khi thay biến (tránh lộ mật khẩu ra màn hình).

SET VERIFY OFF

-- Tablespace riêng cho bảng tạm của LogMiner (Debezium tạo bảng LOG_MINING_FLUSH)
CREATE TABLESPACE logminer_tbs DATAFILE '/opt/oracle/oradata/FREE/logminer_tbs.dbf'
  SIZE 25M REUSE AUTOEXTEND ON MAXSIZE UNLIMITED;
ALTER SESSION SET CONTAINER = FREEPDB1;
CREATE TABLESPACE logminer_tbs DATAFILE '/opt/oracle/oradata/FREE/FREEPDB1/logminer_tbs.dbf'
  SIZE 25M REUSE AUTOEXTEND ON MAXSIZE UNLIMITED;
ALTER SESSION SET CONTAINER = CDB$ROOT;

CREATE USER &1 IDENTIFIED BY "&2"
  DEFAULT TABLESPACE logminer_tbs QUOTA UNLIMITED ON logminer_tbs CONTAINER = ALL;

GRANT CREATE SESSION, SET CONTAINER          TO &1 CONTAINER = ALL;
GRANT SELECT ON V_$DATABASE                  TO &1 CONTAINER = ALL;
GRANT FLASHBACK ANY TABLE                    TO &1 CONTAINER = ALL;
GRANT SELECT ANY TABLE                       TO &1 CONTAINER = ALL;
GRANT SELECT_CATALOG_ROLE                    TO &1 CONTAINER = ALL;
GRANT EXECUTE_CATALOG_ROLE                   TO &1 CONTAINER = ALL;
GRANT SELECT ANY TRANSACTION                 TO &1 CONTAINER = ALL;
GRANT LOGMINING                              TO &1 CONTAINER = ALL;
GRANT CREATE TABLE, LOCK ANY TABLE, CREATE SEQUENCE TO &1 CONTAINER = ALL;
GRANT EXECUTE ON DBMS_LOGMNR                 TO &1 CONTAINER = ALL;
GRANT EXECUTE ON DBMS_LOGMNR_D               TO &1 CONTAINER = ALL;
GRANT SELECT ON V_$LOG                       TO &1 CONTAINER = ALL;
GRANT SELECT ON V_$LOG_HISTORY               TO &1 CONTAINER = ALL;
GRANT SELECT ON V_$LOGMNR_LOGS               TO &1 CONTAINER = ALL;
GRANT SELECT ON V_$LOGMNR_CONTENTS           TO &1 CONTAINER = ALL;
GRANT SELECT ON V_$LOGMNR_PARAMETERS         TO &1 CONTAINER = ALL;
GRANT SELECT ON V_$LOGFILE                   TO &1 CONTAINER = ALL;
GRANT SELECT ON V_$ARCHIVED_LOG              TO &1 CONTAINER = ALL;
GRANT SELECT ON V_$ARCHIVE_DEST_STATUS       TO &1 CONTAINER = ALL;
GRANT SELECT ON V_$TRANSACTION               TO &1 CONTAINER = ALL;
GRANT SELECT ON V_$MYSTAT                    TO &1 CONTAINER = ALL;
GRANT SELECT ON V_$STATNAME                  TO &1 CONTAINER = ALL;

EXIT
