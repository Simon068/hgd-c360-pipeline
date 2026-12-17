-- User cho Debezium Oracle connector (LogMiner), De P1 muc 3 (L267).
-- CDB nen dung common user (tien to C##), co quyen o ca CDB$ROOT lan FREEPDB1:
-- LogMiner chay o CDB$ROOT, con bang nguon nam trong PDB.
-- Chay bang SYSDBA o CDB, ten user + mat khau lay tu docker/.env (DBZ_USER, DBZ_PASSWORD), KHONG ghi vao file:
--   docker exec -i oracle sqlplus / as sysdba @/opt/sql/cdc/03_debezium_user.sql <DBZ_USER> <DBZ_PASSWORD>
-- SET VERIFY OFF: sqlplus khong in lai cau lenh sau khi thay bien (tranh lo mat khau ra man hinh).

SET VERIFY OFF

-- Tablespace rieng cho bang tam cua LogMiner (Debezium tao bang LOG_MINING_FLUSH)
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
