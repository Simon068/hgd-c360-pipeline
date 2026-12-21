-- View loc nghiep vu + khu trung theo MA_CD tren Mirror (De Phan 2 muc 1).
-- Tao / cap nhat bang user DHUB:
--   docker exec -i oracle sqlplus dhub/<DST_PASSWORD>@//localhost:1521/FREEPDB1 @/opt/sql/c360/04_v_nhankhau_hop_le.sql
--
-- Dau vao : DHUB.MIR_VSS_HO_GD_NHANKHAU (nhieu dong / MA_CD: 1 nguoi o nhieu ho)
-- Dau ra  : moi MA_CD con dong hop le -> DUNG 1 dong (dong moi nhat), giu nguyen 111 cot nhu Mirror.
--           MA_CD khong con dong hop le nao -> khong xuat hien (Near Real-time dung dieu nay de DELETE khoi C360).
--
-- Buoc 1 - Loc nghiep vu (bieu thuc dung nguyen van De Phan 2 muc 1):
--   loai NVL(TYPEID, 'ZZ') IN ('GT','GM','GG','GK')   -> bien dong giam / dong ma
--   loai NVL(TRANG_THAI_DUYET, 0) IN (1,3,4)          -> cho duyet / tu choi / huy
--   NVL bat buoc: TYPEID / TRANG_THAI_DUYET NULL o rat nhieu dong. Khong NVL thi NULL NOT IN (...)
--   ra UNKNOWN va dong do bi loai nham.
-- Buoc 2 - Khu trung (De Phan 2 muc 1): trong cac dong hop le cung MA_CD, chon 1 dong theo
--   MODIFY_DATE giam dan -> CREATED_DATE giam dan -> ID giam dan.
--   NULLS LAST: Oracle mac dinh dat NULL LEN DAU khi DESC -> dong thieu ngay se "thang" neu khong ghi.
--   ROW_NUMBER (khong dung GROUP BY + MAX): MAX lay gia tri lon nhat TUNG COT rieng le, khong lay
--   duoc NGUYEN 1 dong.
--
-- PARTITION BY MA_CD: loc theo MA_CD viet san (MA_CD = :x, MA_CD IN (danh sach)) thi Oracle day dieu kien
-- vao trong view -> di index, chi tinh cac MA_CD do. NHUNG "MA_CD IN (SELECT ... FROM Queue)" thi KHONG day
-- duoc -> quet ca bang Mirror (da kiem bang execution plan 21/12). Procedure 10 phai tranh cach viet nay.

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
    -- buoc 1: loc nghiep vu
    WHERE  NVL(m.TYPEID, 'ZZ') NOT IN ('GT', 'GM', 'GG', 'GK')
      AND  NVL(m.TRANG_THAI_DUYET, 0) NOT IN (1, 3, 4)
)
-- buoc 2: chi giu dong moi nhat cua moi MA_CD
WHERE RN = 1;

EXIT;
