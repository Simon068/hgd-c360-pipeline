-- Nâng redo log từ 2 nhóm x 10MB (mặc định của image) lên 3 nhóm x 200MB.
-- Lý do (Đề Phần 1 mục 3, lag khi đẩy hàng trăm nghìn dòng): redo nhỏ thì Oracle chuyển log liên tục,
-- LogMiner phải mở / đọc nhiều file archive nhỏ, Debezium chậm và lag tăng.
-- Chạy bằng SYSDBA ở CDB:
--   docker exec -i -e NLS_LANG=.AL32UTF8 oracle sqlplus / as sysdba @/opt/sql/cdc/02_resize_redo_logs.sql
-- Nhóm 1, 2 chỉ xóa được khi INACTIVE: script chuyển log + checkpoint trước khi xóa.

ALTER DATABASE ADD LOGFILE GROUP 3 ('/opt/oracle/oradata/FREE/redo03.log') SIZE 200M;
ALTER DATABASE ADD LOGFILE GROUP 4 ('/opt/oracle/oradata/FREE/redo04.log') SIZE 200M;
ALTER DATABASE ADD LOGFILE GROUP 5 ('/opt/oracle/oradata/FREE/redo05.log') SIZE 200M;

-- Đưa nhóm hiện hành sang nhóm mới, ghi hết xuống đĩa để nhóm 1, 2 thành INACTIVE
ALTER SYSTEM SWITCH LOGFILE;
ALTER SYSTEM SWITCH LOGFILE;
ALTER SYSTEM SWITCH LOGFILE;
ALTER SYSTEM CHECKPOINT GLOBAL;
ALTER SYSTEM ARCHIVE LOG CURRENT;

SELECT group#, bytes/1024/1024 AS mb, status, archived FROM v$log ORDER BY group#;

-- Log xoay vòng 1->2->3->4->5->1...: sau 3 lần chuyển, nhóm hiện hành có thể rơi lại vào 1 hoặc 2.
-- Xóa nhóm 1 trước, chuyển log + checkpoint thêm 1 lần rồi mới xóa nhóm 2.
ALTER DATABASE DROP LOGFILE GROUP 1;
ALTER SYSTEM SWITCH LOGFILE;
ALTER SYSTEM CHECKPOINT GLOBAL;
ALTER DATABASE DROP LOGFILE GROUP 2;

SELECT group#, bytes/1024/1024 AS mb, status, archived FROM v$log ORDER BY group#;
EXIT
