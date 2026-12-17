-- User cho Debezium Oracle connector (LogMiner), De P1 muc 3 (L267).
-- CDB nen dung common user (tien to C##), co quyen o ca CDB$ROOT lan FREEPDB1:
-- LogMiner chay o CDB$ROOT, con bang nguon nam trong PDB.
-- Chay bang SYSDBA o CDB, mat khau lay tu docker/.env (DBZ_PASSWORD), KHONG ghi vao file:
--   docker exec -i oracle sqlplus / as sysdba @/opt/sql/cdc/03_debezium_user.sql <DBZ_PASSWORD>

-- Tablespace rieng cho bang tam cua LogMiner (Debezium tao bang LOG_MINING_FLUSH)
CREATE TABLESPACE logminer_tbs DATAFILE '/opt/oracle/oradata/FREE/logminer_tbs.dbf'
  SIZE 25M REUSE AUTOEXTEND ON MAXSIZE UNLIMITED;
ALTER SESSION SET CONTAINER = FREEPDB1;
CREATE TABLESPACE logminer_tbs DATAFILE '/opt/oracle/oradata/FREE/FREEPDB1/logminer_tbs.dbf'
  SIZE 25M REUSE AUTOEXTEND ON MAXSIZE UNLIMITED;
ALTER SESSION SET CONTAINER = CDB$ROOT;

CREATE USER c##dbzuser IDENTIFIED BY "&1"
  DEFAULT TABLESPACE logminer_tbs QUOTA UNLIMITED ON logminer_tbs CONTAINER = ALL;

GRANT CREATE SESSION, SET CONTAINER          TO c##dbzuser CONTAINER = ALL;
GRANT SELECT ON V_$DATABASE                  TO c##dbzuser CONTAINER = ALL;
GRANT FLASHBACK ANY TABLE                    TO c##dbzuser CONTAINER = ALL;
GRANT SELECT ANY TABLE                       TO c##dbzuser CONTAINER = ALL;
GRANT SELECT_CATALOG_ROLE                    TO c##dbzuser CONTAINER = ALL;
GRANT EXECUTE_CATALOG_ROLE                   TO c##dbzuser CONTAINER = ALL;
GRANT SELECT ANY TRANSACTION                 TO c##dbzuser CONTAINER = ALL;
GRANT LOGMINING                              TO c##dbzuser CONTAINER = ALL;
GRANT CREATE TABLE, LOCK ANY TABLE, CREATE SEQUENCE TO c##dbzuser CONTAINER = ALL;
GRANT EXECUTE ON DBMS_LOGMNR                 TO c##dbzuser CONTAINER = ALL;
GRANT EXECUTE ON DBMS_LOGMNR_D               TO c##dbzuser CONTAINER = ALL;
GRANT SELECT ON V_$LOG                       TO c##dbzuser CONTAINER = ALL;
GRANT SELECT ON V_$LOG_HISTORY               TO c##dbzuser CONTAINER = ALL;
GRANT SELECT ON V_$LOGMNR_LOGS               TO c##dbzuser CONTAINER = ALL;
GRANT SELECT ON V_$LOGMNR_CONTENTS           TO c##dbzuser CONTAINER = ALL;
GRANT SELECT ON V_$LOGMNR_PARAMETERS         TO c##dbzuser CONTAINER = ALL;
GRANT SELECT ON V_$LOGFILE                   TO c##dbzuser CONTAINER = ALL;
GRANT SELECT ON V_$ARCHIVED_LOG              TO c##dbzuser CONTAINER = ALL;
GRANT SELECT ON V_$ARCHIVE_DEST_STATUS       TO c##dbzuser CONTAINER = ALL;
GRANT SELECT ON V_$TRANSACTION               TO c##dbzuser CONTAINER = ALL;
GRANT SELECT ON V_$MYSTAT                    TO c##dbzuser CONTAINER = ALL;
GRANT SELECT ON V_$STATNAME                  TO c##dbzuser CONTAINER = ALL;

EXIT
