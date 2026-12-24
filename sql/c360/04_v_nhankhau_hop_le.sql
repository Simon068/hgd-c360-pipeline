-- View lọc nghiệp vụ + khử trùng theo MA_CD trên Mirror (Đề Phần 2 mục 1).
-- Tạo / cập nhật bằng user DHUB:
--   docker exec -i -e NLS_LANG=.AL32UTF8 oracle sqlplus dhub/<DST_PASSWORD>@//localhost:1521/FREEPDB1 @/opt/sql/c360/04_v_nhankhau_hop_le.sql
--
-- Đầu vào: MIR_VSS_HO_GD_NHANKHAU (1 người ở nhiều hộ -> nhiều dòng cùng MA_CD).
-- Đầu ra: mỗi MA_CD còn dòng hợp lệ -> đúng 1 dòng (mới nhất), giữ nguyên 111 cột như Mirror.
--   MA_CD không còn dòng hợp lệ nào thì không xuất hiện; Near Real-time dựa vào đó để DELETE khỏi C360.
--
-- Bước 1, lọc nghiệp vụ (biểu thức theo nguyên văn Đề Phần 2 mục 1): loại TYPEID GT/GM/GG/GK
--   (biến động giảm / đóng mã) và TRANG_THAI_DUYET 1/3/4 (chờ duyệt / từ chối / hủy).
--   Cần NVL vì 2 cột này NULL ở nhiều dòng; NULL NOT IN (...) ra UNKNOWN và dòng bị loại nhầm.
-- Bước 2, khử trùng: chọn 1 dòng theo MODIFY_DATE giảm dần -> CREATED_DATE giảm dần -> ID giảm dần.
--   NULLS LAST vì khi DESC Oracle mặc định đặt NULL lên đầu. Dùng ROW_NUMBER, không dùng GROUP BY + MAX
--   (MAX lấy giá trị lớn nhất của từng cột riêng lẻ, không lấy nguyên 1 dòng).
--
-- Lọc MA_CD = :x hoặc MA_CD IN (danh sách) thì Oracle đẩy điều kiện vào view và đi index,
-- "MA_CD IN (SELECT ... FROM Queue)" thì không đẩy được, quét cả bảng Mirror. Procedure 10 tránh cách viết này.

CREATE OR REPLACE VIEW DHUB.V_C360_NHANKHAU_HOP_LE AS
SELECT MA_CD, MA_CN, MA_HO_GD, HO_TEN, HO_TEN_KHAC, GIOI_TINH, NGAY_SINH, NOI_SINH, NGAY_KS,
       SO_GIAY_KS, NOI_KS, QH_CHU_HO, SO_CMTND, NGAY_CAP_CMTND, NOI_CAP_CMTND, SO_HC, NGAY_CAP_HC,
       NOI_CAP_HC, DIA_CHI, DC_LIEN_LAC, EMAIL_ACC, PHONE_NUMBER, MA_TINH, MA_HUYEN, MA_XA,
       NGHE_NGHIEP, QUOC_TICH, IS_ALIVE, DEAD_DATE, IS_BH, LOAI_BH, MA_BH, CREATED_DATE, MODIFY_DATE,
       MA_NV, GHI_CHU, MA_THE, MA_SO, ISSYNCH, NGAY_BATDAU, NGAY_HETHAN, MA_THON, ISCHU_HO,
       TEN_DOITUONG_BH, TEN_TINH, TEN_HUYEN, TEN_XA, TEN_THON, TEN_QH_CHUHO, MA_DOITUONG_BH,
       STATUS, CARD_ID, TYPEID, NGAY_PHATSINH, NGUOI_KE_KHAI, TRAN_STATUS, TRANG_THAI, MA_TINH_KS,
       MA_HUYEN_KS, MA_XA_KS, TEN_TINH_KS, TEN_HUYEN_KS, TEN_XA_KS, ID, MA_OFFLINE, NGAY_SINH_BK,
       MA_HUYEN_IMPORT, ID_CA, NGOAI_TINH, MA_NV_TAO, MA_TINH_THE, USER_NGOAI_TINH, MA_THE_MOI,
       CARD_ID_MOI, SYNC_TST, MA_CD_OLD, HO_TEN_UNSIGNED, USER_ID, USER_ID_TINH, USER_ID_TW,
       TRANG_THAI_DUYET, TYPE_PM, USER_UPDATE, LY_DO_PHE_DUYET, APPROVED_DATE, TEN_CHA_ME,
       KEY_SL, DM_DAN_TOC_ID, NGAY_TAO_HC, USER_HC_ID, USER_HC, USER_DUYET_HC_ID, USER_DUYET_HC,
       NGAY_DUYET_HC, LY_DO_HC, USER_DMS, USER_DMS_ID, NGAY_DE_NGHI_DMS, USER_DUYET_DMS_ID,
       USER_DUYET_DMS, NGAY_DUYET_DMS, LY_DO_DMS, LOCK_DATA, MA_TINH_LH, MA_HUYEN_LH, MA_XA_LH,
       XAC_THUC_BCA, DANG_TG, SO_CCCD, TRANG_THAI_QUET, TRANG_THAI_XAC_THUC_BCA
FROM (
    SELECT m.*,
           ROW_NUMBER() OVER (
               PARTITION BY m.MA_CD
               ORDER BY m.MODIFY_DATE  DESC NULLS LAST,
                        m.CREATED_DATE DESC NULLS LAST,
                        m.ID           DESC NULLS LAST
           ) AS RN
    FROM   DHUB.MIR_VSS_HO_GD_NHANKHAU m
    -- bước 1: lọc nghiệp vụ
    WHERE  NVL(m.TYPEID, 'ZZ') NOT IN ('GT', 'GM', 'GG', 'GK')
      AND  NVL(m.TRANG_THAI_DUYET, 0) NOT IN (1, 3, 4)
)
-- bước 2: chỉ giữ dòng mới nhất của mỗi MA_CD
WHERE RN = 1;

EXIT;
