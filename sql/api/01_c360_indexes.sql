-- Index trên bảng C360 phục vụ 4 API (Đề Phần 3 mục 3: "Thiết kế bộ Index tối ưu trên bảng C360").
-- Chạy 1 lần bằng user DHUB, sau 06_c360_table.sql:
--   docker exec -i -e NLS_LANG=.AL32UTF8 oracle sqlplus dhub/<DST_PASSWORD>@//localhost:1521/FREEPDB1 @/opt/sql/api/01_c360_indexes.sql
--
-- Mỗi index ứng với 1 cách tra cứu, để không quét full bảng (Đề mục 5, Hiệu năng):
--   API 1 / 2, tầng 1 MA_CD        -> PK_C360_THONG_TIN_CA_NHAN (đã có ở 06)
--   API 1 / 2, tầng 2 MA_CD_OLD    -> IX_C360_MA_CD_OLD
--   API 1 / 2, tầng 3 SO_DINH_DANH -> IX_C360_SO_DINH_DANH
--   API 3 họ tên + ngày sinh       -> IX_C360_TEN_NGAY_SINH (họ tên so bằng, ngày sinh lọc tiếp trong index)
--   API 4 con trỏ (SYNC_DATE, ID)  -> IX_C360_SYNC_DATE_ID (đọc theo đúng thứ tự index, dừng sớm khi đủ trang),
--                                     IX_C360_DA_XOA_SYNC_DATE_ID cho phần người đã xóa.
--                                     Thêm MA_CD: ID ở nguồn không có ràng buộc duy nhất, có thể trống hoặc trùng.
--                                     COMPRESS 1: sau Full Load mọi dòng cùng SYNC_DATE, lưu 1 lần cho mỗi khối.
-- Cột NULL không vào index B-tree: MA_CD_OLD chỉ vài trăm dòng có giá trị nên index rất nhỏ.
-- Full Load C360 (09) nạp kiểu direct-path, Oracle dựng lại index 1 lần cuối lô; Near Real-time (10)
-- cập nhật index theo từng dòng MERGE / DELETE.

CREATE INDEX DHUB.IX_C360_MA_CD_OLD     ON DHUB.C360_THONG_TIN_CA_NHAN (MA_CD_OLD);
CREATE INDEX DHUB.IX_C360_SO_DINH_DANH  ON DHUB.C360_THONG_TIN_CA_NHAN (SO_DINH_DANH);
CREATE INDEX DHUB.IX_C360_TEN_NGAY_SINH ON DHUB.C360_THONG_TIN_CA_NHAN (HO_TEN_KHONG_DAU, NGAY_SINH);
CREATE INDEX DHUB.IX_C360_SYNC_DATE_ID  ON DHUB.C360_THONG_TIN_CA_NHAN (SYNC_DATE, NVL(ID, '-'), MA_CD) COMPRESS 1;
CREATE INDEX DHUB.IX_C360_DA_XOA_SYNC_DATE_ID ON DHUB.C360_DA_XOA (SYNC_DATE, NVL(ID, '-'), MA_CD);

EXIT;
