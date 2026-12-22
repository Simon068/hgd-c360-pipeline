-- User chi doc cho cong cu BI (Superset). Chi duoc SELECT cac view V_BI_* (cap o 01_bi_views.sql),
-- khong ghi duoc vao C360 / Mirror.
-- Chay 1 lan bang SYS (ten va mat khau lay tu docker/.env: BI_USER / BI_PASSWORD, KHONG ghi vao file):
--   sqlplus sys/<ORACLE_PASSWORD>@//localhost:1521/FREEPDB1 as sysdba @/opt/sql/bi/00_bi_user.sql <BI_USER> <BI_PASSWORD>
SET VERIFY OFF

CREATE USER &1 IDENTIFIED BY "&2";
GRANT CREATE SESSION TO &1;

EXIT;
