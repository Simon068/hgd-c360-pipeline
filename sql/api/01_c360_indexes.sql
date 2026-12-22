-- Index tren bang C360 phuc vu 4 API (De Phan 3 muc 3: "Thiet ke bo Index toi uu tren bang C360").
-- Chay 1 lan bang user DHUB, sau 06_c360_table.sql:
--   docker exec -i oracle sqlplus dhub/<DST_PASSWORD>@//localhost:1521/FREEPDB1 @/opt/sql/api/01_c360_indexes.sql
--
-- Moi index ung voi 1 cach tra cuu, de khong quet full bang (De muc 5, Hieu nang):
--   API 1 / 2, tang 1 MA_CD        -> PK_C360_THONG_TIN_CA_NHAN (da co o 06)
--   API 1 / 2, tang 2 MA_CD_OLD    -> IX_C360_MA_CD_OLD
--   API 1 / 2, tang 3 SO_DINH_DANH -> IX_C360_SO_DINH_DANH
--   API 3 ho ten + ngay sinh       -> IX_C360_TEN_NGAY_SINH (ho ten so bang, ngay sinh loc tiep trong index)
--   API 4 con tro (SYNC_DATE, ID)  -> IX_C360_SYNC_DATE_ID (doc theo dung thu tu index, dung som khi du trang)
-- Cot NULL khong vao index B-tree: MA_CD_OLD chi vai tram dong co gia tri nen index rat nho.
-- Full Load C360 (09) nap kieu direct-path, Oracle dung lai index 1 lan cuoi lo; Near Real-time (10)
-- cap nhat index theo tung dong MERGE / DELETE.

CREATE INDEX DHUB.IX_C360_MA_CD_OLD     ON DHUB.C360_THONG_TIN_CA_NHAN (MA_CD_OLD);
CREATE INDEX DHUB.IX_C360_SO_DINH_DANH  ON DHUB.C360_THONG_TIN_CA_NHAN (SO_DINH_DANH);
CREATE INDEX DHUB.IX_C360_TEN_NGAY_SINH ON DHUB.C360_THONG_TIN_CA_NHAN (HO_TEN_KHONG_DAU, NGAY_SINH);
CREATE INDEX DHUB.IX_C360_SYNC_DATE_ID  ON DHUB.C360_THONG_TIN_CA_NHAN (SYNC_DATE, ID);

EXIT;
