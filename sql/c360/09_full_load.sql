-- Full Load C360: nap lai toan bo bang C360 tu view chuan hoa (De P2 muc 5, L300, L306).
-- Tao / cap nhat bang user DHUB:
--   docker exec -i oracle sqlplus dhub/<DST_PASSWORD>@//localhost:1521/FREEPDB1 @/opt/sql/c360/09_full_load.sql
-- Chay:  EXEC DHUB.C360_FULL_LOAD
--
-- Cac buoc:
--   1. Dat TAM_DUNG = 1. Lo Near Real-time dang chay giu khoa dong nay, nen lenh UPDATE tu CHO
--      den khi lo do COMMIT xong; tu day Near Real-time thay co la dung.
--   2. TRUNCATE bang C360.
--   3. Xoa cac dong Queue dang thay, ROI MOI doc Mirror. Thu tu nay quan trong:
--        * dong Queue da xoa -> thay doi cua no da COMMIT truoc luc doc -> chac chan co trong ban nap
--        * thay doi COMMIT sau buoc xoa -> dong Queue con nguyen -> phut sau Near Real-time xu ly
--   4. Nap tu view 05, go co, COMMIT 1 lan.
--
-- Hong giua chung: Queue duoc ROLLBACK. Neu da TRUNCATE thi GIU co tam dung (C360 dang trong,
-- cho Near Real-time chay se ra bang thieu nguoi) -> sua loi roi chay lai C360_FULL_LOAD.

CREATE OR REPLACE PROCEDURE DHUB.C360_FULL_LOAD AS
    v_bat_dau      TIMESTAMP := SYSTIMESTAMP;
    v_da_truncate  BOOLEAN   := FALSE;
    v_tam_dung     NUMBER;
    v_so_dong      NUMBER;
    v_loi          VARCHAR2(2000);
BEGIN
    UPDATE DHUB.C360_SYNC_CONTROL SET TAM_DUNG = 1, CAP_NHAT_LUC = SYSDATE WHERE ID = 1;
    COMMIT;

    EXECUTE IMMEDIATE 'TRUNCATE TABLE DHUB.C360_THONG_TIN_CA_NHAN';
    v_da_truncate := TRUE;

    -- TRUNCATE tu COMMIT nen phai khoa lai: chan 2 Full Load chay cung luc
    SELECT TAM_DUNG INTO v_tam_dung FROM DHUB.C360_SYNC_CONTROL WHERE ID = 1 FOR UPDATE;

    DELETE FROM DHUB.C360_QUEUE;

    INSERT /*+ APPEND */ INTO DHUB.C360_THONG_TIN_CA_NHAN (
        MA_CD, MA_CD_OLD, MA_HO_GD, ID, HO_TEN, HO_TEN_KHONG_DAU, GIOI_TINH, IS_ALIVE,
        NGAY_SINH, NGAY_SINH_GOC, SO_DINH_DANH, SO_CMTND_GOC, SO_DIEN_THOAI,
        MA_DAN_TOC, TEN_DAN_TOC, MA_QUOC_TICH, TEN_QUOC_TICH,
        MA_TINH, MA_XA, MA_TINH_GOC, MA_XA_GOC,
        MA_TINH_LH, MA_XA_LH, MA_TINH_LH_GOC, MA_XA_LH_GOC,
        MA_TINH_KS, MA_XA_KS, MA_TINH_KS_GOC, MA_XA_KS_GOC,
        DQ_FLAGS, SYNC_DATE)
    SELECT
        MA_CD, MA_CD_OLD, MA_HO_GD, ID, HO_TEN, HO_TEN_KHONG_DAU, GIOI_TINH, IS_ALIVE,
        NGAY_SINH, NGAY_SINH_GOC, SO_DINH_DANH, SO_CMTND_GOC, SO_DIEN_THOAI,
        MA_DAN_TOC, TEN_DAN_TOC, MA_QUOC_TICH, TEN_QUOC_TICH,
        MA_TINH, MA_XA, MA_TINH_GOC, MA_XA_GOC,
        MA_TINH_LH, MA_XA_LH, MA_TINH_LH_GOC, MA_XA_LH_GOC,
        MA_TINH_KS, MA_XA_KS, MA_TINH_KS_GOC, MA_XA_KS_GOC,
        DQ_FLAGS, SYSDATE
    FROM DHUB.V_C360_CHUAN_HOA;
    v_so_dong := SQL%ROWCOUNT;

    UPDATE DHUB.C360_SYNC_CONTROL SET TAM_DUNG = 0, CAP_NHAT_LUC = SYSDATE WHERE ID = 1;
    INSERT INTO DHUB.C360_SYNC_LOG (LOAI, BAT_DAU, KET_THUC, TRANG_THAI, SO_KHOA, SO_MERGE, SO_DELETE)
    VALUES ('FULL_LOAD', v_bat_dau, SYSTIMESTAMP, 'OK', v_so_dong, v_so_dong, 0);
    COMMIT;
EXCEPTION
    WHEN OTHERS THEN
        v_loi := SUBSTR(SQLERRM, 1, 2000);
        ROLLBACK;
        IF NOT v_da_truncate THEN
            UPDATE DHUB.C360_SYNC_CONTROL SET TAM_DUNG = 0, CAP_NHAT_LUC = SYSDATE WHERE ID = 1;
        END IF;
        INSERT INTO DHUB.C360_SYNC_LOG (LOAI, BAT_DAU, KET_THUC, TRANG_THAI, LOI)
        VALUES ('FULL_LOAD', v_bat_dau, SYSTIMESTAMP, 'LOI', v_loi);
        COMMIT;
        RAISE;
END C360_FULL_LOAD;
/

SHOW ERRORS PROCEDURE DHUB.C360_FULL_LOAD

EXIT;
