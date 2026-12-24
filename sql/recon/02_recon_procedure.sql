-- Procedure doi soat giua cac tang: Nguon <-> Mirror <-> C360 (De Phan 3 muc 1).
-- Tao / cap nhat bang user DHUB (sau 01_recon_tables.sql):
--   docker exec -i oracle sqlplus dhub/<DST_PASSWORD>@//localhost:1521/FREEPDB1 @/opt/sql/recon/02_recon_procedure.sql
-- Chay:  EXEC DHUB.RECON_CHAY            (mac dinh lay 1000 nguoi nhieu ho lam mau)
--        EXEC DHUB.RECON_CHAY(p_so_mau => 200)
-- Xem ket qua lan moi nhat:
--   SELECT * FROM DHUB.RECON_KET_QUA WHERE RUN_ID = (SELECT MAX(ID) FROM DHUB.RECON_RUN) AND KET_QUA <> 'DAT'
--
-- 3 nhom kiem tra, moi chi tieu ghi 1 dong vao RECON_KET_QUA:
--   1. NGUON_MIRROR : so dong tong + theo tung ma tinh; do tre (thay doi cu nhat chua sang Mirror)
--   2. MIRROR_C360  : so cong dan hop le = so dong C360; mau nguoi nhieu ho lay dung dong moi nhat;
--                     khong con nguoi da bi xoa / bi loai tren C360
--   3. CHAT_LUONG   : so dong sach hoan toan, so dong dinh tung co (chi thong ke)
--
-- DOC LAP voi C360: kiem tra 2 KHONG dung lai view 04 / 05. Bo loc va thu tu chon dong viet lai
-- theo nguyen van De; neu dung lai view, view sai thi doi soat cung sai theo va van bao khop.
--
-- Moi cau INSERT ... SELECT doc nguon va dich trong CUNG 1 cau lenh -> Oracle cho cung 1 thoi diem
-- doc (read consistency), nen 2 so dem duoc so voi nhau cong bang. Giua cac cau lenh thi khong:
-- CDC / Near Real-time dang chay co the lam lech tam thoi; chay lai sau 1-2 phut de phan biet
-- lech that voi tre.

CREATE OR REPLACE PROCEDURE DHUB.RECON_CHAY (p_so_mau IN NUMBER DEFAULT 1000) AS
    v_run   NUMBER;
    v_lech  NUMBER;
    v_loi   VARCHAR2(2000);
BEGIN
    INSERT INTO DHUB.RECON_RUN (BAT_DAU) VALUES (SYSDATE) RETURNING ID INTO v_run;

    -- ===== 1. Nguon <-> Mirror: so dong tong va theo tung ma tinh (ma nhu nguon ghi, ke ca ma ban) =====
    INSERT INTO DHUB.RECON_KET_QUA (RUN_ID, NHOM, CHI_TIEU, PHAM_VI, GIA_TRI_1, GIA_TRI_2, KET_QUA)
    WITH n AS (SELECT NVL(MA_TINH, '(trong)') AS K, COUNT(*) AS C
               FROM VSS.VSS_HO_GD_NHANKHAU GROUP BY NVL(MA_TINH, '(trong)')),
         m AS (SELECT NVL(MA_TINH, '(trong)') AS K, COUNT(*) AS C
               FROM DHUB.MIR_VSS_HO_GD_NHANKHAU GROUP BY NVL(MA_TINH, '(trong)')),
         t AS (SELECT NVL(n.K, m.K) AS K, NVL(n.C, 0) AS CN, NVL(m.C, 0) AS CM
               FROM n FULL OUTER JOIN m ON m.K = n.K)
    SELECT v_run, 'NGUON_MIRROR', 'SO_DONG', K, CN, CM, CASE WHEN CN = CM THEN 'DAT' ELSE 'LECH' END
    FROM (SELECT 'TONG' AS K, SUM(CN) AS CN, SUM(CM) AS CM FROM t
          UNION ALL
          SELECT K, CN, CM FROM t);

    -- Do tre: sua CCCD khong doi so dong, nen chi dem dong thi khong thay CDC dang dung.
    -- GIA_TRI_2 = so giay thay doi CU NHAT chua sang Mirror da phai cho (0 = theo kip).
    -- Khong lay hieu 2 moc MAX: Mirror im lang tu hom qua thi hieu do ra ca chuc nghin giay du
    -- thay doi moi chi vua cho 1 phut.
    INSERT INTO DHUB.RECON_KET_QUA (RUN_ID, NHOM, CHI_TIEU, PHAM_VI, GIA_TRI_1, GIA_TRI_2, KET_QUA, GHI_CHU)
    SELECT v_run, 'NGUON_MIRROR', 'DO_TRE_GIAY', 'TONG', 0,
           CASE WHEN n.MX > NVL(m.MX, n.MX - 1) THEN
               ROUND((SYSDATE - (SELECT MIN(x.MODIFY_DATE) FROM VSS.VSS_HO_GD_NHANKHAU x
                                 WHERE x.MODIFY_DATE > NVL(m.MX, x.MODIFY_DATE - 1))) * 86400)
           ELSE 0 END,
           CASE WHEN n.MX <= NVL(m.MX, n.MX - 1) THEN 'DAT' ELSE 'LECH' END,
           'MODIFY_DATE moi nhat: nguon ' || TO_CHAR(n.MX, 'DD/MM HH24:MI:SS')
           || ', Mirror ' || TO_CHAR(m.MX, 'DD/MM HH24:MI:SS')
    FROM (SELECT MAX(MODIFY_DATE) AS MX FROM VSS.VSS_HO_GD_NHANKHAU) n,
         (SELECT MAX(MODIFY_DATE) AS MX FROM DHUB.MIR_VSS_HO_GD_NHANKHAU) m;

    -- ===== 2a. So cong dan hop le duy nhat tren Mirror = so dong C360 (cong thuc nguyen van De) =====
    INSERT INTO DHUB.RECON_KET_QUA (RUN_ID, NHOM, CHI_TIEU, PHAM_VI, GIA_TRI_1, GIA_TRI_2, KET_QUA)
    SELECT v_run, 'MIRROR_C360', 'SO_CONG_DAN', 'TONG', m.C, c.C,
           CASE WHEN m.C = c.C THEN 'DAT' ELSE 'LECH' END
    FROM (SELECT COUNT(DISTINCT MA_CD) AS C FROM DHUB.MIR_VSS_HO_GD_NHANKHAU
          WHERE  NVL(TYPEID, 'ZZ') NOT IN ('GT', 'GM', 'GG', 'GK')
            AND  NVL(TRANG_THAI_DUYET, 0) NOT IN (1, 3, 4)) m,
         (SELECT COUNT(*) AS C FROM DHUB.C360_THONG_TIN_CA_NHAN) c;

    -- ===== 2b. Mau nguoi nhieu ho: C360 phai lay dung dong hop le co MODIFY_DATE moi nhat =====
    -- So: dong duoc chon (ID, MA_HO_GD) va cac gia tri goc lay tu dong do (dia chi, ngay sinh, giay to).
    -- DECODE(a, b, 1, 0) = 1 coi NULL = NULL la bang nhau.
    INSERT INTO DHUB.RECON_KET_QUA (RUN_ID, NHOM, CHI_TIEU, PHAM_VI, GIA_TRI_1, GIA_TRI_2, KET_QUA, GHI_CHU)
    WITH mau AS (
        -- Nguoi co >= 2 ho, TINH CA dong bi loai: mau co ca ca kho (dong moi nhat bi loc -> phai
        -- lui ve dong cu; khong con dong hop le -> phai vang mat tren C360).
        -- Ngau nhien: moi lan chay xet mot nhom nguoi khac, nhieu lan chay phu duoc nhieu nguoi hon.
        SELECT MA_CD FROM DHUB.MIR_VSS_HO_GD_NHANKHAU
        GROUP  BY MA_CD
        HAVING COUNT(DISTINCT MA_HO_GD) >= 2
        ORDER  BY DBMS_RANDOM.VALUE
        FETCH  FIRST p_so_mau ROWS ONLY
    ),
    moi_nhat AS (
        SELECT * FROM (
            SELECT m.*, ROW_NUMBER() OVER (
                       PARTITION BY m.MA_CD
                       ORDER BY m.MODIFY_DATE DESC NULLS LAST, m.CREATED_DATE DESC NULLS LAST,
                                m.ID DESC NULLS LAST) AS RN
            FROM   DHUB.MIR_VSS_HO_GD_NHANKHAU m
            WHERE  m.MA_CD IN (SELECT MA_CD FROM mau)
              AND  NVL(m.TYPEID, 'ZZ') NOT IN ('GT', 'GM', 'GG', 'GK')
              AND  NVL(m.TRANG_THAI_DUYET, 0) NOT IN (1, 3, 4))
        WHERE RN = 1
    ),
    so AS (
        SELECT s.MA_CD,
               CASE WHEN e.MA_CD IS NULL AND c.MA_CD IS NULL THEN 1
                    WHEN e.MA_CD IS NULL OR  c.MA_CD IS NULL THEN 0
                    WHEN DECODE(c.ID, e.ID, 1, 0) = 1
                     AND DECODE(c.MA_HO_GD, e.MA_HO_GD, 1, 0) = 1
                     AND DECODE(c.MA_TINH_GOC, e.MA_TINH, 1, 0) = 1
                     AND DECODE(c.MA_XA_GOC, e.MA_XA, 1, 0) = 1
                     AND DECODE(c.NGAY_SINH_GOC, e.NGAY_SINH, 1, 0) = 1
                     AND DECODE(c.SO_CMTND_GOC, e.SO_CMTND, 1, 0) = 1
                     -- dong moi nhat co CCCD 12 so thi C360 phai mang dung so do.
                     -- NVL: REGEXP_LIKE(NULL) la "khong biet", NOT cua no cung "khong biet" -> nguoi
                     -- khong co CCCD bi tinh nham la khong khop.
                     AND (NOT REGEXP_LIKE(NVL(TRIM(e.SO_CCCD), '-'), '^[0-9]{12}$')
                          OR c.SO_DINH_DANH = TRIM(e.SO_CCCD))
                    THEN 1 ELSE 0 END AS KHOP
        FROM   mau s
        LEFT   JOIN moi_nhat e ON e.MA_CD = s.MA_CD
        LEFT   JOIN DHUB.C360_THONG_TIN_CA_NHAN c ON c.MA_CD = s.MA_CD
    )
    SELECT v_run, 'MIRROR_C360', 'NHIEU_HO_MAU', 'MAU', COUNT(*), NVL(SUM(KHOP), 0),
           CASE WHEN COUNT(*) = NVL(SUM(KHOP), 0) THEN 'DAT' ELSE 'LECH' END,
           -- danh sach co the dai hon 4000 ky tu (gioi han chuoi): cat truoc roi moi noi chu vao
           CASE WHEN COUNT(*) > NVL(SUM(KHOP), 0) THEN
               'Khong khop: ' || SUBSTR(LISTAGG(CASE WHEN KHOP = 0 THEN MA_CD END, ', ' ON OVERFLOW TRUNCATE)
                                        WITHIN GROUP (ORDER BY MA_CD), 1, 480)
           END
    FROM   so;

    -- ===== 2c. Khong con nguoi tren C360 ma Mirror khong con dong hop le (bi xoa het / bi loai) =====
    -- Cung voi 2a (2 so bang nhau) -> tap nguoi 2 ben trung khop hoan toan.
    INSERT INTO DHUB.RECON_KET_QUA (RUN_ID, NHOM, CHI_TIEU, PHAM_VI, GIA_TRI_1, GIA_TRI_2, KET_QUA, GHI_CHU)
    -- Dem du moi ma con sot, chi lay 20 ma dau lam vi du
    SELECT v_run, 'MIRROR_C360', 'CON_SOT', 'TONG', 0, COUNT(*),
           CASE WHEN COUNT(*) = 0 THEN 'DAT' ELSE 'LECH' END,
           CASE WHEN COUNT(*) > 0 THEN SUBSTR('Vi du: ' || LISTAGG(CASE WHEN STT <= 20 THEN MA_CD END, ', ')
                                                WITHIN GROUP (ORDER BY MA_CD), 1, 500) END
    FROM  (SELECT c.MA_CD, ROW_NUMBER() OVER (ORDER BY c.MA_CD) STT
           FROM   DHUB.C360_THONG_TIN_CA_NHAN c
           WHERE NOT EXISTS (
                 SELECT 1 FROM DHUB.MIR_VSS_HO_GD_NHANKHAU m
                 WHERE  m.MA_CD = c.MA_CD
                   AND  NVL(m.TYPEID, 'ZZ') NOT IN ('GT', 'GM', 'GG', 'GK')
                   AND  NVL(m.TRANG_THAI_DUYET, 0) NOT IN (1, 3, 4)));

    -- ===== 3. Chat luong: so dong sach hoan toan va so dong dinh tung co (chi thong ke) =====
    -- GIA_TRI_1 = tong so dong C360, GIA_TRI_2 = so dong cua chi tieu
    INSERT INTO DHUB.RECON_KET_QUA (RUN_ID, NHOM, CHI_TIEU, PHAM_VI, GIA_TRI_1, GIA_TRI_2, KET_QUA)
    SELECT v_run, 'CHAT_LUONG', 'SACH_HOAN_TOAN', 'TONG', COUNT(*),
           COUNT(CASE WHEN DQ_FLAGS IS NULL THEN 1 END), 'THONG_KE'
    FROM   DHUB.C360_THONG_TIN_CA_NHAN;

    -- so khop ca ma co (';X;') de 'XA_KHONG_MAP' khong khop nham vao chuoi khac
    INSERT INTO DHUB.RECON_KET_QUA (RUN_ID, NHOM, CHI_TIEU, PHAM_VI, GIA_TRI_1, GIA_TRI_2, KET_QUA)
    SELECT v_run, 'CHAT_LUONG', 'CO_LOI', f.COLUMN_VALUE,
           (SELECT COUNT(*) FROM DHUB.C360_THONG_TIN_CA_NHAN),
           (SELECT COUNT(*) FROM DHUB.C360_THONG_TIN_CA_NHAN c
            WHERE INSTR(';' || c.DQ_FLAGS || ';', ';' || f.COLUMN_VALUE || ';') > 0),
           'THONG_KE'
    FROM   TABLE(SYS.ODCIVARCHAR2LIST(
               'TINH_KHONG_MAP', 'XA_KHONG_MAP', 'XA_MO_HO', 'TINH_LECH_XA', 'NGAY_SINH_LOI',
               'SDT_LOI', 'KHONG_SO_DINH_DANH', 'QUOC_TICH_KHONG_MAP', 'DAN_TOC_KHONG_MAP')) f;

    SELECT COUNT(*) INTO v_lech FROM DHUB.RECON_KET_QUA WHERE RUN_ID = v_run AND KET_QUA = 'LECH';
    UPDATE DHUB.RECON_RUN
    SET    KET_THUC = SYSDATE, KET_QUA = CASE WHEN v_lech = 0 THEN 'DAT' ELSE 'LECH' END
    WHERE  ID = v_run;
    COMMIT;
EXCEPTION
    WHEN OTHERS THEN
        v_loi := SUBSTR(SQLERRM, 1, 2000);
        ROLLBACK;
        INSERT INTO DHUB.RECON_RUN (BAT_DAU, KET_THUC, KET_QUA, LOI)
        VALUES (SYSDATE, SYSDATE, 'LOI', v_loi);
        COMMIT;
        RAISE;
END RECON_CHAY;
/

SHOW ERRORS PROCEDURE DHUB.RECON_CHAY

EXIT;
