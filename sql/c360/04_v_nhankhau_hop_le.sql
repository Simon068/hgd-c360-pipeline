-- View lọc nghiệp vụ + khử trùng theo MA_CD trên Mirror (Đề Phần 2 mục 1).
-- Tạo / cập nhật bằng user DHUB:
--   docker exec -i -e NLS_LANG=.AL32UTF8 oracle sqlplus dhub/<DST_PASSWORD>@//localhost:1521/FREEPDB1 @/opt/sql/c360/04_v_nhankhau_hop_le.sql
--
-- Đầu vào: MIR_VSS_HO_GD_NHANKHAU (1 người ở nhiều hộ -> nhiều dòng cùng MA_CD).
-- Đầu ra: mỗi MA_CD còn dòng hợp lệ -> đúng 1 dòng (mới nhất), giữ nguyên các cột của Mirror.
--   Mã hộ '-' là giá trị Mirror ghi thay cho mã hộ để trống ở nguồn, ở đây đổi lại thành NULL.
--   MA_CD không còn dòng hợp lệ nào thì không xuất hiện; Near Real-time dựa vào đó để DELETE khỏi C360.
--
-- Bước 1, lọc nghiệp vụ (biểu thức theo nguyên văn Đề Phần 2 mục 1): loại TYPEID GT/GM/GG/GK
--   (biến động giảm / đóng mã) và TRANG_THAI_DUYET 1/3/4 (chờ duyệt / từ chối / hủy).
--   Cần NVL vì 2 cột này NULL ở nhiều dòng; NULL NOT IN (...) ra UNKNOWN và dòng bị loại nhầm.
--   UPPER(TRIM(...)): 'gt' hay 'GT ' vẫn là mã đóng, không để lọt lên C360 vì cách gõ.
-- Bước 2, khử trùng: chọn 1 dòng theo MODIFY_DATE giảm dần -> CREATED_DATE giảm dần -> ID giảm dần.
--   NULLS LAST vì khi DESC Oracle mặc định đặt NULL lên đầu. Dùng ROW_NUMBER, không dùng GROUP BY + MAX
--   (MAX lấy giá trị lớn nhất của từng cột riêng lẻ, không lấy nguyên 1 dòng).
--   MODIFY_DATE từ ngày mai trở đi là ngày nhập sai: coi như không có ngày sửa (xếp cuối), dòng vẫn giữ.
--   So theo ngày, không theo giờ. Qua ngày đó thì hết là tương lai, DAG c360_danh_muc cho tính lại (10).
--
-- Lọc MA_CD = :x hoặc MA_CD IN (danh sách) thì Oracle đẩy điều kiện vào view và đi index,
-- "MA_CD IN (SELECT ... FROM Queue)" thì không đẩy được, quét cả bảng Mirror. Procedure 10 dùng JOIN kèm hint.
--
-- Hint DYNAMIC_SAMPLING: bộ lọc bọc cột trong NVL / UPPER / TRIM nên thống kê của cột không dùng được, Oracle đoán
-- cả bảng 1 triệu dòng chỉ còn 7 dòng rồi chọn cách chạy cho 7 dòng. Có hint thì nó đọc thử vài khối để ước lượng.

CREATE OR REPLACE VIEW DHUB.V_C360_NHANKHAU_HOP_LE AS
SELECT MA_CD, NULLIF(MA_HO_GD, '-') AS MA_HO_GD, HO_TEN, GIOI_TINH, NGAY_SINH, SO_CMTND, PHONE_NUMBER, MA_TINH, MA_XA, QUOC_TICH,
       IS_ALIVE, CREATED_DATE, MODIFY_DATE, TYPEID, MA_TINH_KS, MA_XA_KS, ID, MA_CD_OLD,
       TRANG_THAI_DUYET, DM_DAN_TOC_ID, MA_TINH_LH, MA_XA_LH, SO_CCCD
FROM (
    SELECT /*+ DYNAMIC_SAMPLING(m 4) */ m.*,
           ROW_NUMBER() OVER (
               PARTITION BY m.MA_CD
               ORDER BY CASE WHEN m.MODIFY_DATE < TRUNC(SYSDATE) + 1 THEN m.MODIFY_DATE END
                                       DESC NULLS LAST,
                        m.CREATED_DATE DESC NULLS LAST,
                        m.ID           DESC NULLS LAST
           ) AS RN
    FROM   DHUB.MIR_VSS_HO_GD_NHANKHAU m
    -- bước 1: lọc nghiệp vụ
    WHERE  NVL(UPPER(TRIM(m.TYPEID)), 'ZZ') NOT IN ('GT', 'GM', 'GG', 'GK')
      AND  NVL(m.TRANG_THAI_DUYET, 0) NOT IN (1, 3, 4)
)
-- bước 2: chỉ giữ dòng mới nhất của mỗi MA_CD
WHERE RN = 1;

EXIT;
