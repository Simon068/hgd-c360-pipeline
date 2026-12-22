-- User rieng cho REST API (De Phan 3 muc 3). Chi doc C360 va bang key, chi ghi them Audit Log
-- (quyen cap o 02_api_tables.sql); khong sua duoc C360 / Mirror.
-- Chay 1 lan bang SYS (ten va mat khau lay tu docker/.env: API_USER / API_PASSWORD, KHONG ghi vao file):
--   sqlplus sys/<ORACLE_PASSWORD>@//localhost:1521/FREEPDB1 as sysdba @/opt/sql/api/00_api_user.sql <API_USER> <API_PASSWORD>
SET VERIFY OFF

CREATE USER &1 IDENTIFIED BY "&2";
GRANT CREATE SESSION TO &1;

EXIT;
