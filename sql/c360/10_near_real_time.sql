-- Near Real-time C360: moi phut lay cac MA_CD trong Queue, tinh lai qua view 05 (De P2 muc 5, L301-306).
-- Tao / cap nhat bang user DHUB:
--   docker exec -i oracle sqlplus dhub/<DST_PASSWORD>@//localhost:1521/FREEPDB1 @/opt/sql/c360/10_near_real_time.sql
-- Chay tay:  EXEC DHUB.C360_NEAR_REAL_TIME
-- Tam dung job:  EXEC DBMS_SCHEDULER.DISABLE('DHUB.JOB_C360_NEAR_REAL_TIME')
--
-- Moi LO (toi da p_co_lo dong Queue) la 1 transaction:
--   khoa Sync Control -> lay + xoa dong Queue -> MERGE nguoi con hop le -> DELETE nguoi khong con -> COMMIT
-- Loi thi ROLLBACK: dong Queue hien lai, phut sau xu ly lai -> khong mat thay doi.
--
-- v_cut (L305): moc ID lon nhat luc bat dau, de 1 lan chay co diem dung (dong den sau de phut sau).
-- ID nho co the COMMIT SAU ID lon, nen KHONG duoc xu ly roi moi "DELETE WHERE ID <= v_cut": dong
-- ID nho vua COMMIT o giua se bi xoa ma chua xu ly. O day DELETE ... RETURNING lay va xoa bang
-- CUNG 1 lenh: chi dong nhin thay moi bi xoa, va dong bi xoa chac chan duoc xu ly.
-- Dong chua COMMIT thi lenh nay khong thay, khong dung toi -> nam lai cho lan chay sau.
--
-- Doc Mirror SAU khi lay Queue nen luon thay thay doi da sinh ra dong Queue do.

CREATE OR REPLACE PROCEDURE DHUB.C360_NEAR_REAL_TIME (p_co_lo IN NUMBER DEFAULT 5000) AS
    v_cut       NUMBER;
    v_tam_dung  NUMBER;
    v_ma_cd     SYS.ODCIVARCHAR2LIST;
    v_bat_dau   TIMESTAMP;
    v_so_khoa   NUMBER;
    v_so_merge  NUMBER;
    v_so_delete NUMBER;
    v_loi       VARCHAR2(2000);
BEGIN
    SELECT MAX(ID) INTO v_cut FROM DHUB.C360_QUEUE;

    WHILE v_cut IS NOT NULL LOOP
        v_bat_dau := SYSTIMESTAMP;

        -- giu khoa den COMMIT: Full Load muon chay phai cho lo nay xong
        SELECT TAM_DUNG INTO v_tam_dung FROM DHUB.C360_SYNC_CONTROL WHERE ID = 1 FOR UPDATE;
        IF v_tam_dung = 1 THEN
            COMMIT;
            EXIT;
        END IF;

        DELETE FROM DHUB.C360_QUEUE
        WHERE  ID IN (SELECT ID FROM DHUB.C360_QUEUE WHERE ID <= v_cut
                      ORDER BY ID FETCH FIRST p_co_lo ROWS ONLY)
        RETURNING MA_CD BULK COLLECT INTO v_ma_cd;
        IF v_ma_cd.COUNT = 0 THEN
            COMMIT;
            EXIT;
        END IF;

        INSERT INTO DHUB.C360_QUEUE_BATCH (MA_CD)
        SELECT DISTINCT COLUMN_VALUE FROM TABLE(v_ma_cd);
        v_so_khoa := SQL%ROWCOUNT;

        -- CROSS APPLY: hoi view theo TUNG MA_CD -> di index cua Mirror.
        -- Viet "WHERE MA_CD IN (SELECT ... )" thi Oracle quet ca bang Mirror.
        MERGE INTO DHUB.C360_THONG_TIN_CA_NHAN c
        USING (
            SELECT v.*
            FROM   DHUB.C360_QUEUE_BATCH b
            CROSS  APPLY (SELECT * FROM DHUB.V_C360_CHUAN_HOA x WHERE x.MA_CD = b.MA_CD) v
        ) s
        ON (c.MA_CD = s.MA_CD)
        WHEN MATCHED THEN UPDATE SET
            c.MA_CD_OLD = s.MA_CD_OLD, c.MA_HO_GD = s.MA_HO_GD, c.ID = s.ID,
            c.HO_TEN = s.HO_TEN, c.HO_TEN_KHONG_DAU = s.HO_TEN_KHONG_DAU,
            c.GIOI_TINH = s.GIOI_TINH, c.IS_ALIVE = s.IS_ALIVE,
            c.NGAY_SINH = s.NGAY_SINH, c.NGAY_SINH_GOC = s.NGAY_SINH_GOC,
            c.SO_DINH_DANH = s.SO_DINH_DANH, c.SO_CMTND_GOC = s.SO_CMTND_GOC,
            c.SO_DIEN_THOAI = s.SO_DIEN_THOAI,
            c.MA_DAN_TOC = s.MA_DAN_TOC, c.TEN_DAN_TOC = s.TEN_DAN_TOC,
            c.MA_QUOC_TICH = s.MA_QUOC_TICH, c.TEN_QUOC_TICH = s.TEN_QUOC_TICH,
            c.MA_TINH = s.MA_TINH, c.MA_XA = s.MA_XA,
            c.MA_TINH_GOC = s.MA_TINH_GOC, c.MA_XA_GOC = s.MA_XA_GOC,
            c.MA_TINH_LH = s.MA_TINH_LH, c.MA_XA_LH = s.MA_XA_LH,
            c.MA_TINH_LH_GOC = s.MA_TINH_LH_GOC, c.MA_XA_LH_GOC = s.MA_XA_LH_GOC,
            c.MA_TINH_KS = s.MA_TINH_KS, c.MA_XA_KS = s.MA_XA_KS,
            c.MA_TINH_KS_GOC = s.MA_TINH_KS_GOC, c.MA_XA_KS_GOC = s.MA_XA_KS_GOC,
            c.DQ_FLAGS = s.DQ_FLAGS, c.SYNC_DATE = SYSDATE
        WHEN NOT MATCHED THEN INSERT (
            MA_CD, MA_CD_OLD, MA_HO_GD, ID, HO_TEN, HO_TEN_KHONG_DAU, GIOI_TINH, IS_ALIVE,
            NGAY_SINH, NGAY_SINH_GOC, SO_DINH_DANH, SO_CMTND_GOC, SO_DIEN_THOAI,
            MA_DAN_TOC, TEN_DAN_TOC, MA_QUOC_TICH, TEN_QUOC_TICH,
            MA_TINH, MA_XA, MA_TINH_GOC, MA_XA_GOC,
            MA_TINH_LH, MA_XA_LH, MA_TINH_LH_GOC, MA_XA_LH_GOC,
            MA_TINH_KS, MA_XA_KS, MA_TINH_KS_GOC, MA_XA_KS_GOC,
            DQ_FLAGS, SYNC_DATE)
        VALUES (
            s.MA_CD, s.MA_CD_OLD, s.MA_HO_GD, s.ID, s.HO_TEN, s.HO_TEN_KHONG_DAU, s.GIOI_TINH, s.IS_ALIVE,
            s.NGAY_SINH, s.NGAY_SINH_GOC, s.SO_DINH_DANH, s.SO_CMTND_GOC, s.SO_DIEN_THOAI,
            s.MA_DAN_TOC, s.TEN_DAN_TOC, s.MA_QUOC_TICH, s.TEN_QUOC_TICH,
            s.MA_TINH, s.MA_XA, s.MA_TINH_GOC, s.MA_XA_GOC,
            s.MA_TINH_LH, s.MA_XA_LH, s.MA_TINH_LH_GOC, s.MA_XA_LH_GOC,
            s.MA_TINH_KS, s.MA_XA_KS, s.MA_TINH_KS_GOC, s.MA_XA_KS_GOC,
            s.DQ_FLAGS, SYSDATE);
        v_so_merge := SQL%ROWCOUNT;

        -- MA_CD trong lo khong con dong hop le nao (bi xoa, doi ma, bi loai) -> xoa khoi C360 (L303).
        -- Hoi lai view 04, khong chep lai dieu kien loc (L299).
        DELETE FROM DHUB.C360_THONG_TIN_CA_NHAN c
        WHERE  c.MA_CD IN (
            SELECT b.MA_CD FROM DHUB.C360_QUEUE_BATCH b
            MINUS
            SELECT v.MA_CD
            FROM   DHUB.C360_QUEUE_BATCH b
            CROSS  APPLY (SELECT x.MA_CD FROM DHUB.V_C360_NHANKHAU_HOP_LE x WHERE x.MA_CD = b.MA_CD) v);
        v_so_delete := SQL%ROWCOUNT;

        INSERT INTO DHUB.C360_SYNC_LOG (LOAI, BAT_DAU, KET_THUC, TRANG_THAI, SO_KHOA, SO_MERGE, SO_DELETE)
        VALUES ('NEAR_REAL_TIME', v_bat_dau, SYSTIMESTAMP, 'OK', v_so_khoa, v_so_merge, v_so_delete);
        COMMIT;
    END LOOP;
EXCEPTION
    WHEN OTHERS THEN
        v_loi := SUBSTR(SQLERRM, 1, 2000);
        ROLLBACK;
        INSERT INTO DHUB.C360_SYNC_LOG (LOAI, BAT_DAU, KET_THUC, TRANG_THAI, LOI)
        VALUES ('NEAR_REAL_TIME', NVL(v_bat_dau, SYSTIMESTAMP), SYSTIMESTAMP, 'LOI', v_loi);
        COMMIT;
        RAISE;
END C360_NEAR_REAL_TIME;
/

SHOW ERRORS PROCEDURE DHUB.C360_NEAR_REAL_TIME


-- Job chay moi phut. Lan truoc chua xong thi Oracle khong mo them lan nua.
BEGIN
    BEGIN
        DBMS_SCHEDULER.DROP_JOB('DHUB.JOB_C360_NEAR_REAL_TIME', force => TRUE);
    EXCEPTION
        -- ORA-27475: job chua ton tai (lan chay dau)
        WHEN OTHERS THEN
            IF SQLCODE <> -27475 THEN RAISE; END IF;
    END;
    DBMS_SCHEDULER.CREATE_JOB(
        job_name        => 'DHUB.JOB_C360_NEAR_REAL_TIME',
        job_type        => 'STORED_PROCEDURE',
        job_action      => 'DHUB.C360_NEAR_REAL_TIME',
        -- bo lap lich co mui gio rieng (mac dinh gio My), khong theo TZ cua container -> ghi ro gio VN
        start_date      => SYSTIMESTAMP AT TIME ZONE 'Asia/Ho_Chi_Minh',
        repeat_interval => 'FREQ=MINUTELY;INTERVAL=1',
        enabled         => TRUE);
END;
/

EXIT;
