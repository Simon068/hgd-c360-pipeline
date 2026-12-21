-- Nang redo log tu 2 nhom x 10MB (mac dinh image) len 3 nhom x 200MB.
-- Ly do (De Phan 1 muc 3 - lag khi day hang tram nghin dong): redo nho -> Oracle chuyen log lien tuc,
-- LogMiner phai mo/doc nhieu file archive nho -> Debezium cham, lag tang.
-- Chay bang SYSDBA o CDB:
--   docker exec -i oracle sqlplus / as sysdba @/opt/sql/cdc/02_resize_redo_logs.sql
-- Nhom 1, 2 chi xoa duoc khi INACTIVE: script chuyen log + checkpoint truoc khi xoa.

ALTER DATABASE ADD LOGFILE GROUP 3 ('/opt/oracle/oradata/FREE/redo03.log') SIZE 200M;
ALTER DATABASE ADD LOGFILE GROUP 4 ('/opt/oracle/oradata/FREE/redo04.log') SIZE 200M;
ALTER DATABASE ADD LOGFILE GROUP 5 ('/opt/oracle/oradata/FREE/redo05.log') SIZE 200M;

-- Dua nhom hien hanh sang nhom moi, ghi het xuong dia de nhom 1, 2 thanh INACTIVE
ALTER SYSTEM SWITCH LOGFILE;
ALTER SYSTEM SWITCH LOGFILE;
ALTER SYSTEM SWITCH LOGFILE;
ALTER SYSTEM CHECKPOINT GLOBAL;
ALTER SYSTEM ARCHIVE LOG CURRENT;

SELECT group#, bytes/1024/1024 AS mb, status, archived FROM v$log ORDER BY group#;

-- Log xoay vong 1->2->3->4->5->1...: sau 3 lan chuyen, nhom hien hanh co the roi lai vao 1 hoac 2.
-- Xoa nhom 1 truoc, chuyen log + checkpoint them 1 lan roi moi xoa nhom 2.
ALTER DATABASE DROP LOGFILE GROUP 1;
ALTER SYSTEM SWITCH LOGFILE;
ALTER SYSTEM CHECKPOINT GLOBAL;
ALTER DATABASE DROP LOGFILE GROUP 2;

SELECT group#, bytes/1024/1024 AS mb, status, archived FROM v$log ORDER BY group#;
EXIT
