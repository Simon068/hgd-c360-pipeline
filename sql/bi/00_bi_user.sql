-- User chỉ đọc cho công cụ BI (Superset): chỉ được SELECT các view V_BI_* (cấp ở 01_bi_views.sql và
-- 02_bi_views_bo_sung.sql),
-- không ghi được vào C360 / Mirror.
-- Chạy 1 lần bằng SYS (tên và mật khẩu lấy từ docker/.env: BI_USER / BI_PASSWORD, không ghi vào file):
--   sqlplus sys/<ORACLE_PASSWORD>@//localhost:1521/FREEPDB1 as sysdba @/opt/sql/bi/00_bi_user.sql <BI_USER> <BI_PASSWORD>
SET VERIFY OFF

CREATE USER &1 IDENTIFIED BY "&2";
GRANT CREATE SESSION TO &1;

EXIT;
