-- Chuẩn bị Oracle nguồn cho CDC (Đề Phần 1 mục 3): bật ARCHIVELOG + supplemental logging mức DB.
-- Chạy bằng SYSDBA ở CDB (xác thực hệ điều hành trong container, không cần mật khẩu):
--   docker exec oracle mkdir -p /opt/oracle/oradata/FREE/fra
--   docker exec -i -e NLS_LANG=.AL32UTF8 oracle sqlplus / as sysdba @/opt/sql/cdc/01_enable_archivelog.sql
-- DB sẽ SHUTDOWN / STARTUP một lần; dữ liệu trên volume giữ nguyên.

-- Nơi lưu archive log (LogMiner đọc lại thay đổi từ đây khi redo đã bị ghi đè).
-- 80G: image gvenzl slim không có RMAN nên archive log không xóa được
-- theo cách thông thường, cộng dồn qua các lần chạy; FRA đầy thì Oracle dừng ghi. Dựng luồng
-- ở 8 triệu dòng sinh khoảng 45 GB (ước tính từ lần chạy 100.000 dòng). Đây là mức trần, chỉ chiếm đĩa
-- khi có log thật. Đổi trên DB đang chạy: ALTER SYSTEM như dòng dưới (không cần khởi động lại).
ALTER SYSTEM SET db_recovery_file_dest_size = 80G SCOPE=BOTH;
ALTER SYSTEM SET db_recovery_file_dest = '/opt/oracle/oradata/FREE/fra' SCOPE=BOTH;

SHUTDOWN IMMEDIATE
STARTUP MOUNT
ALTER DATABASE ARCHIVELOG;
ALTER DATABASE OPEN;
ALTER PLUGGABLE DATABASE ALL OPEN;
ALTER PLUGGABLE DATABASE ALL SAVE STATE;

-- Supplemental logging tối thiểu mức DB (bắt buộc với LogMiner).
-- Mức bảng (ALL COLUMNS) bật riêng cho bảng nguồn ở 04_table_supplemental_log.sql.
ALTER DATABASE ADD SUPPLEMENTAL LOG DATA;

SELECT log_mode, supplemental_log_data_min FROM v$database;
EXIT
