-- View danh muc dia ban DANG HIEU LUC tren Mirror (De Phan 2 muc 2).
-- Cap tinh: IS_CAP_XA = 0. Cap xa: MA_CHA tro vao 1 tinh CUNG dang hieu luc.
-- Danh muc that (helper gui 22/12) lech mo ta cua De muc 2.4, lam theo du lieu that (QA #3):
-- khong co cot STATUS, ma tinh 2 so ('01'), MA_CHA cua tinh la '0003' (dong TW da het hieu luc)
-- chu khong NULL -> khong dung STATUS va MA_CHA IS NULL de loc / nhan dien tinh.
-- View chi loc, khong tach chuoi MA_DBHC_SN: viec tach lam 1 lan khi lam moi bang Map.
--
-- Quy uoc ten doi tuong:
--   V_    = View
--   C360_ = thuoc tang C360 (chuan hoa)
--   DM_   = Danh Muc
--   _HL   = dang Hieu Luc
--
-- Cot cua danh muc dia ban (ten giu nguyen nhu bang nguon VSS_DM_DBHC, De muc 2.4):
--   MA_DBHC           = Ma Dia Ban Hanh Chinh: ma tinh 2 so ('01') hoac ma xa 5 so ('00004')
--   MA_CHA            = Ma Cha: ma tinh chua xa nay; dong tinh la '0003' (TW)
--   TEN               = Ten don vi ('Thanh pho Ha Noi')
--   MA_DBHC_SN        = Ma DBHC Sap Nhap: cac ma CU da gop vao don vi nay, cach nhau ';'
--                       vd xa '00004' -> '00013;00004;00019;00022', tinh '33' -> '33;34'
--   TINH_TRANG        = '1' la dang dung
--   IS_CAP_XA         = 1 la cap xa, 0 la cap tinh
--   NGAY_HIEU_LUC / NGAY_HET_HIEU_LUC = khoang thoi gian don vi co hieu luc


-- V_C360_DM_DBHC_HL: moi dong danh muc (ca tinh lan xa) DANG HIEU LUC.
-- Dieu kien hieu luc dat o DUY NHAT view nay; 2 view duoi dung lai, sua 1 cho la du.
-- Quy uoc mui gio: moc NGAY_HIEU_LUC / NGAY_HET_HIEU_LUC (TIMESTAMP khong mui gio) la GIO VIET NAM.
-- Container Oracle chay gio VN (TZ trong docker-compose.yml) nen SYSDATE = gio VN.
-- Dung SYSDATE (khong mui gio), KHONG dung SYSTIMESTAMP (co mui gio): so voi SYSTIMESTAMP, Oracle
-- gan mui gio cua SESSION cho cot -> ket qua thay doi theo cong cu chay (DBeaver / sqlplus).
CREATE OR REPLACE VIEW DHUB.V_C360_DM_DBHC_HL AS
SELECT MA_DBHC, MA_CHA, TEN, MA_DBHC_SN, IS_CAP_XA
-- danh muc dia ban tren Mirror (ban sao nguon)
FROM   DHUB.MIR_VSS_DM_DBHC
WHERE  TINH_TRANG = '1'
  -- da bat dau hieu luc (NULL = khong ghi ngay bat dau -> coi nhu da hieu luc)
  AND  (NGAY_HIEU_LUC IS NULL OR NGAY_HIEU_LUC <= SYSDATE)
  -- chua het hieu luc (NULL = chua het)
  AND  (NGAY_HET_HIEU_LUC IS NULL OR NGAY_HET_HIEU_LUC > SYSDATE);


-- V_C360_DM_TINH_HL: chi cac TINH dang hieu luc (IS_CAP_XA = 0).
CREATE OR REPLACE VIEW DHUB.V_C360_DM_TINH_HL AS
SELECT MA_DBHC, TEN, MA_DBHC_SN
FROM   DHUB.V_C360_DM_DBHC_HL
WHERE  IS_CAP_XA = 0;


-- V_C360_DM_XA_HL: chi cac XA (IS_CAP_XA = 1) dang hieu luc VA co tinh cha cung dang hieu luc.
-- Alias: x = dong danh muc (lay du lieu xa tu day), t = tinh dang hieu luc.
CREATE OR REPLACE VIEW DHUB.V_C360_DM_XA_HL AS
SELECT x.MA_DBHC, x.MA_CHA, x.TEN, x.MA_DBHC_SN
FROM   DHUB.V_C360_DM_DBHC_HL x
-- dieu kien noi: ma tinh = ma cha cua xa
JOIN   DHUB.V_C360_DM_TINH_HL t ON t.MA_DBHC = x.MA_CHA
WHERE  x.IS_CAP_XA = 1;

EXIT;
