-- User riêng cho REST API (Đề Phần 3 mục 3): chỉ đọc C360 và bảng key, chỉ ghi thêm Audit Log
-- (quyền cấp ở 02_api_tables.sql); không sửa được C360 / Mirror.
-- Chạy 1 lần bằng SYS (tên và mật khẩu lấy từ docker/.env: API_USER / API_PASSWORD, không ghi vào file):
--   sqlplus sys/<ORACLE_PASSWORD>@//localhost:1521/FREEPDB1 as sysdba @/opt/sql/api/00_api_user.sql <API_USER> <API_PASSWORD>
SET VERIFY OFF

CREATE USER &1 IDENTIFIED BY "&2";
GRANT CREATE SESSION TO &1;

EXIT;
