-- Kiểm chứng dữ liệu sau khi chạy Script 1 (python -m generator.seed).
-- Chạy bằng user VSS:
--   docker exec -it -e NLS_LANG=.AL32UTF8 oracle sqlplus vss/<SRC_PASSWORD>@//localhost:1521/FREEPDB1 @/opt/sql/source/verify_seed.sql
-- Đối chiếu số dòng từng ca với bảng "So dong theo tung ca" mà seed.py in ra.
-- Tên ca khớp tag của seed.py; mục 4-9 (mã tỉnh, mã xã, ngày sinh, giấy tờ, số điện thoại, quốc tịch)
-- bỏ tiền tố của tag (vd tag tinh_0nn = dạng 0nn ở mục 4, ngay_sinh_year_only = year_only ở mục 6).

SET DEFINE OFF
SET FEEDBACK OFF
SET PAGESIZE 200
SET LINESIZE 150
COLUMN bang  FORMAT A22
COLUMN nhom  FORMAT A12
COLUMN ca    FORMAT A20
COLUMN ma_dbhc FORMAT A8
COLUMN ten   FORMAT A30

PROMPT
PROMPT == 1. So dong 4 bang
SELECT 'VSS_HO_GD_NHANKHAU' bang, COUNT(*) so_dong FROM vss_ho_gd_nhankhau
UNION ALL SELECT 'VSS_DM_DBHC', COUNT(*) FROM vss_dm_dbhc
UNION ALL SELECT 'VSS_DM_DANTOC', COUNT(*) FROM vss_dm_dantoc
UNION ALL SELECT 'VSS_DM_QUOC_TICH', COUNT(*) FROM vss_dm_quoc_tich;

PROMPT
PROMPT == 2. So cong dan (MA_CD khac nhau)
SELECT COUNT(DISTINCT ma_cd) so_cong_dan FROM vss_ho_gd_nhankhau;

PROMPT
PROMPT == 2b. Khoa (MA_CD, MA_HO_GD) va ho gia dinh
PROMPT    cap_trung PHAI = 0; ho_nhieu_nguoi PHAI > 0; ho_khong_1_chu_ho PHAI = 0
SELECT 'cap_trung' ca, COUNT(*) so_dong FROM (
  SELECT ma_cd, ma_ho_gd FROM vss_ho_gd_nhankhau
  GROUP BY ma_cd, ma_ho_gd HAVING COUNT(*) > 1)
UNION ALL SELECT 'so_ho', COUNT(DISTINCT ma_ho_gd) FROM vss_ho_gd_nhankhau
UNION ALL SELECT 'ho_nhieu_nguoi', COUNT(*) FROM (
  SELECT ma_ho_gd FROM vss_ho_gd_nhankhau
  GROUP BY ma_ho_gd HAVING COUNT(DISTINCT ma_cd) > 1)
UNION ALL SELECT 'ho_khong_1_chu_ho', COUNT(*) FROM (
  SELECT ma_ho_gd FROM vss_ho_gd_nhankhau
  GROUP BY ma_ho_gd HAVING SUM(CASE WHEN ischu_ho = '1' THEN 1 ELSE 0 END) <> 1);

PROMPT
PROMPT == 3. Trang thai nghiep vu (so dong)
PROMPT    filter_duyet o day = filter_duyet + dup_newest_invalid cua seed.py
PROMPT    dup_newest_invalid o day >= tag (co them dong filter_duyet tinh co = 1)
PROMPT    dup_same_modify PHAI = 0 (cac dong cua 1 nguoi phai co MODIFY_DATE khac nhau)
WITH r AS (
  SELECT n.typeid, n.trang_thai_duyet,
         COUNT(*) OVER (PARTITION BY n.ma_cd) so_ho,
         COUNT(*) OVER (PARTITION BY n.ma_cd, n.modify_date) so_cung_ngay,
         ROW_NUMBER() OVER (PARTITION BY n.ma_cd
                            ORDER BY n.modify_date DESC, n.created_date DESC, n.id DESC) rn
  FROM vss_ho_gd_nhankhau n)
SELECT 'dup_household' ca, COUNT(*) so_dong FROM r WHERE so_ho > 1
UNION ALL SELECT 'dup_same_modify', COUNT(*) FROM r WHERE so_ho > 1 AND so_cung_ngay > 1
UNION ALL SELECT 'dup_newest_invalid', COUNT(*) FROM r WHERE so_ho > 1 AND rn = 1 AND trang_thai_duyet = 1
UNION ALL SELECT 'filter_typeid', COUNT(*) FROM r WHERE typeid IN ('GT', 'GM', 'GG', 'GK')
UNION ALL SELECT 'filter_duyet', COUNT(*) FROM r WHERE trang_thai_duyet IN (1, 3, 4);

PROMPT
PROMPT == 3b. Tung gia tri TYPEID / TRANG_THAI_DUYET (moi dong phai > 0)
PROMPT    loai = bi loc, khong len C360 / giu = hop le. TM, TD la ma GIA DINH
COLUMN gia_tri FORMAT A8
COLUMN loai FORMAT A6
WITH vd AS (
  SELECT 'TYPEID' cot, 'NULL' gia_tri, 'giu' loai FROM dual
  UNION ALL SELECT 'TYPEID', 'TM', 'giu' FROM dual UNION ALL SELECT 'TYPEID', 'TD', 'giu' FROM dual
  UNION ALL SELECT 'TYPEID', 'GT', 'loai' FROM dual UNION ALL SELECT 'TYPEID', 'GM', 'loai' FROM dual
  UNION ALL SELECT 'TYPEID', 'GG', 'loai' FROM dual UNION ALL SELECT 'TYPEID', 'GK', 'loai' FROM dual
  UNION ALL SELECT 'DUYET', 'NULL', 'giu' FROM dual UNION ALL SELECT 'DUYET', '0', 'giu' FROM dual
  UNION ALL SELECT 'DUYET', '2', 'giu' FROM dual
  UNION ALL SELECT 'DUYET', '1', 'loai' FROM dual UNION ALL SELECT 'DUYET', '3', 'loai' FROM dual
  UNION ALL SELECT 'DUYET', '4', 'loai' FROM dual)
SELECT vd.cot nhom, vd.gia_tri, vd.loai,
       (SELECT COUNT(*) FROM vss_ho_gd_nhankhau n
        WHERE (vd.cot = 'TYPEID' AND NVL(n.typeid, 'NULL') = vd.gia_tri)
           OR (vd.cot = 'DUYET' AND NVL(TO_CHAR(n.trang_thai_duyet), 'NULL') = vd.gia_tri)) so_dong
FROM vd ORDER BY 1, 3, 2;

PROMPT
PROMPT == 3c. Nguoi nhieu ho: dong moi nhat khac dong cu o CCCD hoac ngay sinh
PROMPT    nguoi_co_dong_khac ~95% nguoi_nhieu_ho (phan con lai: dong moi nhat cung bi lam ban trung gia tri dong cu)
WITH r AS (
  SELECT n.ma_cd, n.so_cccd, n.ngay_sinh,
         COUNT(*) OVER (PARTITION BY n.ma_cd) so_ho,
         FIRST_VALUE(n.so_cccd) OVER (PARTITION BY n.ma_cd
             ORDER BY n.modify_date DESC, n.created_date DESC, n.id DESC) cccd_moi,
         FIRST_VALUE(n.ngay_sinh) OVER (PARTITION BY n.ma_cd
             ORDER BY n.modify_date DESC, n.created_date DESC, n.id DESC) ns_moi
  FROM vss_ho_gd_nhankhau n)
SELECT 'nguoi_nhieu_ho' ca, COUNT(DISTINCT ma_cd) so_dong FROM r WHERE so_ho > 1
UNION ALL
SELECT 'nguoi_co_dong_khac', COUNT(DISTINCT ma_cd) FROM r
WHERE so_ho > 1
  AND (DECODE(so_cccd, cccd_moi, 0, 1) = 1 OR DECODE(ngay_sinh, ns_moi, 0, 1) = 1);

PROMPT
PROMPT == 3d. TYPEID hop le khac G va IS_ALIVE
PROMPT    typeid_valid_code = tag cua seed.py; gt_con_song PHAI = 0
SELECT 'typeid_valid_code' ca, COUNT(*) so_dong FROM vss_ho_gd_nhankhau
WHERE typeid IS NOT NULL AND typeid NOT LIKE 'G%'
UNION ALL SELECT 'is_alive_0', COUNT(*) FROM vss_ho_gd_nhankhau WHERE is_alive = '0'
UNION ALL SELECT 'is_alive_0_hop_le', COUNT(*) FROM vss_ho_gd_nhankhau
WHERE is_alive = '0' AND NVL(typeid, 'ZZ') NOT IN ('GT', 'GM', 'GG', 'GK')
  AND NVL(trang_thai_duyet, 0) NOT IN (1, 3, 4)
UNION ALL SELECT 'gt_con_song', COUNT(*) FROM vss_ho_gd_nhankhau
WHERE typeid = 'GT' AND NVL(is_alive, '1') <> '0';

PROMPT
PROMPT == 4. Cac dang ma tinh (3 nhom dia chi)
PROMPT    *_old / old_code = ma tinh cu nam trong MA_DBHC_SN cua mot tinh dang hieu luc
WITH v AS (
  SELECT 'MA_TINH' nhom, ma_tinh val FROM vss_ho_gd_nhankhau
  UNION ALL SELECT 'MA_TINH_LH', ma_tinh_lh FROM vss_ho_gd_nhankhau
  UNION ALL SELECT 'MA_TINH_KS', ma_tinh_ks FROM vss_ho_gd_nhankhau),
f AS (
  SELECT nhom, val,
         CASE
           WHEN val IS NULL OR val IN ('00TTT', '000', '00') THEN 'empty'
           WHEN val = '99TTT' THEN 'invalid'
           WHEN REGEXP_LIKE(val, '^[0-9]{2}TTT$') THEN 'nnttt'
           WHEN REGEXP_LIKE(val, '^0[0-9]{2}$') THEN '0nn'
           WHEN REGEXP_LIKE(val, '^[0-9]{1,2}$') THEN 'n_nn'
           ELSE 'khac'
         END dang,
         CASE
           WHEN REGEXP_LIKE(val, '^[0-9]{2}TTT$') THEN SUBSTR(val, 1, 2)
           WHEN REGEXP_LIKE(val, '^0[0-9]{2}$') THEN SUBSTR(val, 2, 2)
           WHEN REGEXP_LIKE(val, '^[0-9]{1,2}$') THEN LPAD(val, 2, '0')
         END cc
  FROM v),
k AS (
  SELECT nhom,
         CASE
           WHEN dang IN ('nnttt', '0nn', 'n_nn') AND EXISTS (
                  SELECT 1 FROM vss_dm_dbhc t
                  WHERE t.is_cap_xa = 0 AND t.tinh_trang = '1'
                    AND (t.ngay_hieu_luc IS NULL OR t.ngay_hieu_luc <= SYSDATE)
                    AND (t.ngay_het_hieu_luc IS NULL OR t.ngay_het_hieu_luc > SYSDATE)
                    AND t.ma_dbhc <> f.cc
                    AND INSTR(';' || t.ma_dbhc_sn || ';', ';' || f.cc || ';') > 0)
             THEN DECODE(dang, 'nnttt', 'old_code', dang || '_old')
           ELSE dang
         END ca
  FROM f)
SELECT nhom, ca, COUNT(*) so_dong,
       ROUND(100 * RATIO_TO_REPORT(COUNT(*)) OVER (PARTITION BY nhom), 1) pct
FROM k GROUP BY nhom, ca ORDER BY nhom, ca;

PROMPT
PROMPT == 5. Cac dang ma xa (3 nhom dia chi)
PROMPT    bu so 0 truoc roi tra danh muc; current gom ca dong tinh_mismatch (dem rieng)
WITH v AS (
  SELECT 'MA_XA' nhom, ma_tinh tinh, ma_xa val FROM vss_ho_gd_nhankhau
  UNION ALL SELECT 'MA_XA_LH', ma_tinh_lh, ma_xa_lh FROM vss_ho_gd_nhankhau
  UNION ALL SELECT 'MA_XA_KS', ma_tinh_ks, ma_xa_ks FROM vss_ho_gd_nhankhau),
tinh AS (
  SELECT ma_dbhc FROM vss_dm_dbhc
  WHERE is_cap_xa = 0 AND tinh_trang = '1'
    AND (ngay_hieu_luc IS NULL OR ngay_hieu_luc <= SYSDATE)
    AND (ngay_het_hieu_luc IS NULL OR ngay_het_hieu_luc > SYSDATE)),
xa AS (
  SELECT ma_dbhc, ma_cha, ma_dbhc_sn FROM vss_dm_dbhc
  WHERE is_cap_xa = 1 AND tinh_trang = '1'
    AND (ngay_hieu_luc IS NULL OR ngay_hieu_luc <= SYSDATE)
    AND (ngay_het_hieu_luc IS NULL OR ngay_het_hieu_luc > SYSDATE)
    AND ma_cha IN (SELECT ma_dbhc FROM tinh)),
k AS (
  SELECT v.nhom, v.tinh, v.val,
         CASE WHEN LENGTH(v.val) < 5 THEN LPAD(v.val, 5, '0') ELSE v.val END ma_day_du
  FROM v),
m AS (
  SELECT k.*,
         (SELECT MAX(x.ma_cha) FROM xa x WHERE x.ma_dbhc = k.ma_day_du) tinh_cua_xa,
         (SELECT COUNT(*) FROM xa x
          WHERE x.ma_dbhc <> k.ma_day_du
            AND INSTR(';' || x.ma_dbhc_sn || ';', ';' || k.ma_day_du || ';') > 0) so_xa_moi
  FROM k),
c AS (
  SELECT nhom,
         CASE
           WHEN val IS NULL OR val IN ('00000', '99999') THEN 'invalid'
           WHEN LENGTH(val) < 5 AND tinh_cua_xa IS NOT NULL THEN 'lost_zero'
           WHEN LENGTH(val) < 5 AND so_xa_moi = 1 THEN 'lost_zero_old'
           WHEN LENGTH(val) < 5 THEN 'khac'
           WHEN tinh_cua_xa IS NOT NULL THEN 'current'
           WHEN so_xa_moi >= 2 THEN 'ambiguous'
           WHEN so_xa_moi = 1 THEN 'old'
           ELSE 'khac'
         END ca
  FROM m
  UNION ALL
  SELECT nhom, 'tinh_mismatch' FROM m
  WHERE LENGTH(val) = 5 AND tinh_cua_xa IS NOT NULL
    AND tinh IN (SELECT ma_dbhc || 'TTT' FROM tinh) AND tinh <> tinh_cua_xa || 'TTT')
SELECT nhom, ca, COUNT(*) so_dong FROM c GROUP BY nhom, ca ORDER BY nhom, ca;

PROMPT
PROMPT == 6. Ngay sinh
PROMPT    full = 8 so, dung lich, tu 19000101 den hom nay
PROMPT    year_only o day = ngay_sinh_year_only + dup_older_year_only cua seed.py
PROMPT    invalid gom ca 17500101 (moc duoi) va 20400101 (tuong lai)
SELECT ca, COUNT(*) so_dong, ROUND(100 * RATIO_TO_REPORT(COUNT(*)) OVER (), 1) pct FROM (
  SELECT CASE
           WHEN ngay_sinh IS NULL THEN 'null'
           WHEN ngay_sinh < 10000
             OR (ngay_sinh >= 10000000 AND MOD(ngay_sinh, 10000) = 0) THEN 'year_only'
           WHEN ngay_sinh BETWEEN 100000 AND 999999
             OR (ngay_sinh >= 10000000 AND MOD(ngay_sinh, 100) = 0) THEN 'year_month'
           WHEN ngay_sinh BETWEEN 19000101 AND TO_NUMBER(TO_CHAR(SYSDATE, 'YYYYMMDD'))
             AND VALIDATE_CONVERSION(TO_CHAR(ngay_sinh) AS DATE, 'YYYYMMDD') = 1 THEN 'full'
           ELSE 'invalid'
         END ca
  FROM vss_ho_gd_nhankhau)
GROUP BY ca ORDER BY ca;

PROMPT
PROMPT == 6b. Ngay sinh ngoai khoang 2 dau (moi dong phai > 0)
SELECT 'moc_duoi_17500101' ca, COUNT(*) so_dong FROM vss_ho_gd_nhankhau WHERE ngay_sinh = 17500101
UNION ALL SELECT 'tuong_lai_20400101', COUNT(*) FROM vss_ho_gd_nhankhau WHERE ngay_sinh = 20400101;

PROMPT
PROMPT == 7. Giay to (CCCD / CMND)
PROMPT    cmnd9_only + null o day = id_cmnd9_only + id_null + dup_older_no_cccd cua seed.py
SELECT ca, COUNT(*) so_dong, ROUND(100 * RATIO_TO_REPORT(COUNT(*)) OVER (), 1) pct FROM (
  SELECT CASE
           WHEN REGEXP_LIKE(so_cccd, '^[0-9]{12}$') THEN 'cccd12'
           WHEN so_cccd IS NULL AND REGEXP_LIKE(so_cmtnd, '^[0-9]{12}$') THEN 'cccd_in_cmnd'
           WHEN so_cccd IS NULL AND REGEXP_LIKE(so_cmtnd, '^[0-9]{9}$') THEN 'cmnd9_only'
           WHEN so_cccd IS NULL AND so_cmtnd IS NULL THEN 'null'
           ELSE 'khac'
         END ca
  FROM vss_ho_gd_nhankhau)
GROUP BY ca ORDER BY ca;

PROMPT
PROMPT == 7b. So dinh danh dung chung >= 2 MA_CD (API se tra 409)
PROMPT    so_nhom >= dup_so_dinh_danh cua seed.py (co the them vai ca trung ngau nhien)
SELECT COUNT(*) so_nhom FROM (
  SELECT so_cccd FROM vss_ho_gd_nhankhau
  WHERE REGEXP_LIKE(so_cccd, '^[0-9]{12}$')
  GROUP BY so_cccd HAVING COUNT(DISTINCT ma_cd) >= 2);

PROMPT
PROMPT == 8. So dien thoai
SELECT ca, COUNT(*) so_dong, ROUND(100 * RATIO_TO_REPORT(COUNT(*)) OVER (), 1) pct FROM (
  SELECT CASE
           WHEN REGEXP_LIKE(phone_number, '^0[0-9]{9}$') THEN 'standard'
           WHEN REGEXP_LIKE(phone_number, '^84[1-9][0-9]{8}$') THEN 'prefix_84'
           WHEN REGEXP_LIKE(phone_number, '^840[0-9]{9}$') THEN 'prefix_840'
           WHEN REGEXP_LIKE(phone_number, '^[1-9][0-9]{8}$') THEN 'missing_zero'
           WHEN INSTR(phone_number, ' ') > 0 THEN 'with_spaces'
           ELSE 'invalid'
         END ca
  FROM vss_ho_gd_nhankhau)
GROUP BY ca ORDER BY ca;

PROMPT
PROMPT == 9. Quoc tich
SELECT ca, COUNT(*) so_dong, ROUND(100 * RATIO_TO_REPORT(COUNT(*)) OVER (), 1) pct FROM (
  SELECT CASE
           WHEN n.quoc_tich = 'VN' THEN 'vn_code'
           WHEN n.quoc_tich = '233' THEN 'vn_id'
           WHEN q.ma IS NOT NULL THEN 'other'
           ELSE 'invalid'
         END ca
  FROM vss_ho_gd_nhankhau n
  LEFT JOIN vss_dm_quoc_tich q ON q.ma = n.quoc_tich)
GROUP BY ca ORDER BY ca;

PROMPT
PROMPT == 10. Dan toc
SELECT CASE WHEN d.id IS NULL THEN 'dan_toc_invalid' ELSE 'hop_le' END ca, COUNT(*) so_dong
FROM vss_ho_gd_nhankhau n
LEFT JOIN vss_dm_dantoc d ON d.id = n.dm_dan_toc_id
GROUP BY CASE WHEN d.id IS NULL THEN 'dan_toc_invalid' ELSE 'hop_le' END
ORDER BY 1;

PROMPT
PROMPT == 11. Ho ten thua khoang trang
SELECT CASE WHEN ho_ten <> TRIM(REGEXP_REPLACE(ho_ten, ' {2,}', ' '))
            THEN 'name_extra_space' ELSE 'sach' END ca, COUNT(*) so_dong
FROM vss_ho_gd_nhankhau
GROUP BY CASE WHEN ho_ten <> TRIM(REGEXP_REPLACE(ho_ten, ' {2,}', ' '))
              THEN 'name_extra_space' ELSE 'sach' END
ORDER BY 1;

PROMPT
PROMPT == 12. Danh muc dia ban (CSV that): so dong theo cap va hieu luc
PROMPT    mong doi: 36 tinh, 3322 xa dang hieu luc; vi du cua De '34' (Thai Binh) va '00013' da het hieu luc
PROMPT    luu y: CSV ghi IS_CAP_XA = 1 cho moi dong HET hieu luc, ke ca tinh cu ('34') va huyen cu,
PROMPT    nen nhom 'xa / het_hieu_luc' gom ca tinh, huyen cu; chi cac dong hieu_luc phan cap dung theo IS_CAP_XA
COLUMN cap FORMAT A6
COLUMN trang_thai FORMAT A14
SELECT cap, trang_thai, COUNT(*) so_dong FROM (
  SELECT DECODE(is_cap_xa, 0, 'tinh', 1, 'xa', 'khac') cap,
         CASE WHEN tinh_trang = '1'
                AND (ngay_hieu_luc IS NULL OR ngay_hieu_luc <= SYSDATE)
                AND (ngay_het_hieu_luc IS NULL OR ngay_het_hieu_luc > SYSDATE)
              THEN 'hieu_luc' ELSE 'het_hieu_luc' END trang_thai
  FROM vss_dm_dbhc)
GROUP BY cap, trang_thai ORDER BY cap, trang_thai;
SELECT ma_dbhc, ten, tinh_trang, ngay_het_hieu_luc FROM vss_dm_dbhc
WHERE ma_dbhc IN ('34', '00013') ORDER BY ma_dbhc, ngay_het_hieu_luc;

PROMPT
PROMPT == 12b. Ca xa mo ho: ma cu nam trong MA_DBHC_SN cua >= 2 xa dang hieu luc
PROMPT    mong doi dung 2 dong do generator them: 00006 (so_tinh = 1), 11956 (so_tinh = 2)
COLUMN ma_cu FORMAT A6
COLUMN xa_moi FORMAT A20
WITH tinh AS (
  SELECT ma_dbhc FROM vss_dm_dbhc
  WHERE is_cap_xa = 0 AND tinh_trang = '1'
    AND (ngay_hieu_luc IS NULL OR ngay_hieu_luc <= SYSDATE)
    AND (ngay_het_hieu_luc IS NULL OR ngay_het_hieu_luc > SYSDATE)),
xa AS (
  SELECT ma_dbhc, ma_cha, ma_dbhc_sn FROM vss_dm_dbhc
  WHERE is_cap_xa = 1 AND tinh_trang = '1'
    AND (ngay_hieu_luc IS NULL OR ngay_hieu_luc <= SYSDATE)
    AND (ngay_het_hieu_luc IS NULL OR ngay_het_hieu_luc > SYSDATE)
    AND ma_cha IN (SELECT ma_dbhc FROM tinh)),
so AS (SELECT LEVEL n FROM dual CONNECT BY LEVEL <= 50),
s AS (
  SELECT x.ma_dbhc, x.ma_cha, TRIM(REGEXP_SUBSTR(x.ma_dbhc_sn, '[^;]+', 1, so.n)) ma_cu
  FROM xa x JOIN so ON so.n <= REGEXP_COUNT(x.ma_dbhc_sn, ';') + 1)
SELECT ma_cu, COUNT(*) so_xa_moi, COUNT(DISTINCT ma_cha) so_tinh,
       LISTAGG(ma_dbhc || '/' || ma_cha, ',') WITHIN GROUP (ORDER BY ma_dbhc) xa_moi
FROM s WHERE ma_cu <> ma_dbhc
GROUP BY ma_cu HAVING COUNT(*) > 1 ORDER BY ma_cu;

PROMPT
PROMPT == 13. Danh muc: VN co ID 233; dan toc co MA nhieu dong (danh muc that: khong co dong nao)
SELECT id, ma, ten FROM vss_dm_quoc_tich WHERE id = 233;
SELECT ma, COUNT(*) so_dong FROM vss_dm_dantoc GROUP BY ma HAVING COUNT(*) > 1 ORDER BY ma;

PROMPT
PROMPT == 14. Gia tri vi du cua De phai xuat hien (so_dong > 0)
COLUMN cot FORMAT A8
COLUMN vi_du FORMAT A8
WITH v AS (
  SELECT 'MA_TINH' cot, ma_tinh val FROM vss_ho_gd_nhankhau
  UNION ALL SELECT 'MA_TINH', ma_tinh_lh FROM vss_ho_gd_nhankhau
  UNION ALL SELECT 'MA_TINH', ma_tinh_ks FROM vss_ho_gd_nhankhau
  UNION ALL SELECT 'MA_XA', ma_xa FROM vss_ho_gd_nhankhau
  UNION ALL SELECT 'MA_XA', ma_xa_lh FROM vss_ho_gd_nhankhau
  UNION ALL SELECT 'MA_XA', ma_xa_ks FROM vss_ho_gd_nhankhau),
vd AS (
  SELECT 'MA_TINH' cot, '01TTT' val FROM dual UNION ALL SELECT 'MA_TINH', '33TTT' FROM dual
  UNION ALL SELECT 'MA_TINH', '34TTT' FROM dual UNION ALL SELECT 'MA_TINH', '001' FROM dual
  UNION ALL SELECT 'MA_TINH', '034' FROM dual UNION ALL SELECT 'MA_TINH', '079' FROM dual
  UNION ALL SELECT 'MA_TINH', '01' FROM dual UNION ALL SELECT 'MA_TINH', '1' FROM dual
  UNION ALL SELECT 'MA_TINH', '34' FROM dual UNION ALL SELECT 'MA_TINH', '79' FROM dual
  UNION ALL SELECT 'MA_TINH', '00TTT' FROM dual UNION ALL SELECT 'MA_TINH', '000' FROM dual
  UNION ALL SELECT 'MA_TINH', '00' FROM dual UNION ALL SELECT 'MA_TINH', '99TTT' FROM dual
  UNION ALL SELECT 'MA_XA', '00004' FROM dual UNION ALL SELECT 'MA_XA', '00013' FROM dual
  UNION ALL SELECT 'MA_XA', '4' FROM dual UNION ALL SELECT 'MA_XA', '13' FROM dual
  UNION ALL SELECT 'MA_XA', '00000' FROM dual UNION ALL SELECT 'MA_XA', '99999' FROM dual)
SELECT vd.cot, vd.val vi_du, COUNT(v.val) so_dong
FROM vd LEFT JOIN v ON v.cot = vd.cot AND v.val = vd.val
GROUP BY vd.cot, vd.val ORDER BY vd.cot, so_dong;

EXIT;
