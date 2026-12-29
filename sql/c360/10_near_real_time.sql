-- Near Real-time C360: mỗi phút lấy các MA_CD trong Queue, tính lại qua view 05 (Đề Phần 2 mục 5).
-- Tạo / cập nhật bằng user DHUB (chạy lại file sẽ tạo lại job):
--   docker exec -i -e NLS_LANG=.AL32UTF8 oracle sqlplus dhub/<DST_PASSWORD>@//localhost:1521/FREEPDB1 @/opt/sql/c360/10_near_real_time.sql
-- Chạy tay: EXEC DHUB.C360_NEAR_REAL_TIME
-- Tạm dừng job: EXEC DBMS_SCHEDULER.DISABLE('DHUB.JOB_C360_NEAR_REAL_TIME')
--
-- Mỗi lô (tối đa p_co_lo dòng Queue) là 1 transaction:
--   khóa Sync Control -> lấy + xóa dòng Queue -> MERGE người còn hợp lệ -> DELETE người không còn -> COMMIT
-- Lỗi thì ROLLBACK: dòng Queue hiện lại, phút sau xử lý lại, không mất thay đổi.
--
-- Lỗi 3 lần liên tiếp thì không phải lỗi tạm thời: 1 hồ sơ hỏng ở đầu Queue sẽ chặn mọi người phía sau.
-- Tìm hồ sơ đó bằng cách chia đôi lô: nửa chạy được thì COMMIT, nửa lỗi chia tiếp đến khi còn 1 dòng,
-- chuyển MA_CD đó sang C360_QUEUE_LOI rồi làm tiếp phần còn lại.
-- Việc tách chỉ được COMMIT cùng lô thành công kế tiếp (hoặc khi Queue đã hết). Đến hồ sơ thứ 11 lỗi liền
-- nhau thì là lỗi chung (hết chỗ, view hỏng), không phải lỗi của hồ sơ: ROLLBACK, giữ nguyên Queue, báo lỗi.
--
-- v_cut: mốc ID lớn nhất lúc bắt đầu, để một lần chạy có điểm dừng (dòng đến sau để phút sau).
-- ID nhỏ có thể COMMIT sau ID lớn, nên không được xử lý xong rồi "DELETE WHERE ID <= v_cut": dòng
-- ID nhỏ vừa COMMIT ở giữa sẽ bị xóa mà chưa xử lý. DELETE ... RETURNING lấy và xóa trong cùng 1 lệnh:
-- chỉ dòng nhìn thấy mới bị xóa, và dòng bị xóa chắc chắn được xử lý; dòng chưa COMMIT nằm lại cho lần sau.
-- Đọc Mirror sau khi lấy Queue nên luôn thấy thay đổi đã sinh ra dòng Queue đó.

CREATE OR REPLACE PROCEDURE DHUB.C360_NEAR_REAL_TIME (p_co_lo IN NUMBER DEFAULT 5000) AS
    v_cut       NUMBER;
    v_tam_dung  NUMBER;
    v_ma_cd     SYS.ODCIVARCHAR2LIST;
    v_bat_dau   TIMESTAMP;
    v_so_khoa   NUMBER;
    v_so_merge  NUMBER;
    v_so_delete NUMBER;
    v_loi       VARCHAR2(2000);
    -- cỡ lô hiện tại: bằng p_co_lo, chỉ nhỏ đi khi đang tìm hồ sơ lỗi
    v_n         NUMBER := p_co_lo;
    v_tach      BOOLEAN := FALSE;
    v_so_lan    NUMBER;
    -- số hồ sơ tách liên tiếp mà chưa có lô nào thành công xen giữa
    v_so_tach   NUMBER := 0;
BEGIN
    SELECT MAX(ID) INTO v_cut FROM DHUB.C360_QUEUE;

    WHILE v_cut IS NOT NULL LOOP
        v_bat_dau := SYSTIMESTAMP;
        v_ma_cd   := SYS.ODCIVARCHAR2LIST();

        -- giữ khóa đến COMMIT: Full Load muốn chạy phải chờ lô này xong
        SELECT TAM_DUNG INTO v_tam_dung FROM DHUB.C360_SYNC_CONTROL WHERE ID = 1 FOR UPDATE;
        IF v_tam_dung = 1 THEN
            COMMIT;
            EXIT;
        END IF;

        SAVEPOINT TRUOC_LO;
        BEGIN
            DELETE FROM DHUB.C360_QUEUE
            WHERE  ID IN (SELECT ID FROM DHUB.C360_QUEUE WHERE ID <= v_cut
                          ORDER BY ID FETCH FIRST v_n ROWS ONLY)
            RETURNING MA_CD BULK COLLECT INTO v_ma_cd;
            IF v_ma_cd.COUNT = 0 THEN
                COMMIT;
                EXIT;
            END IF;

            INSERT INTO DHUB.C360_QUEUE_BATCH (MA_CD)
            SELECT DISTINCT COLUMN_VALUE FROM TABLE(v_ma_cd);
            v_so_khoa := SQL%ROWCOUNT;

            -- CROSS APPLY: hỏi view theo từng MA_CD nên đi index của Mirror,
            -- viết "WHERE MA_CD IN (SELECT ...)" thì Oracle quét cả bảng Mirror.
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

            -- MA_CD trong lô không còn dòng hợp lệ nào (bị xóa, đổi mã, bị loại) -> xóa khỏi C360.
            -- Hỏi lại view 04, không chép lại điều kiện lọc.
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
            -- làm được rồi thì không còn là hồ sơ lỗi
            DELETE FROM DHUB.C360_QUEUE_LOI
            WHERE  MA_CD IN (SELECT MA_CD FROM DHUB.C360_QUEUE_BATCH);
            COMMIT;
            v_so_tach := 0;
            v_n := LEAST(v_n * 2, p_co_lo);
        EXCEPTION
            WHEN OTHERS THEN
                v_loi := SUBSTR(SQLERRM, 1, 1900);
                -- Queue hiện lại, khóa Sync Control vẫn giữ
                ROLLBACK TO TRUOC_LO;

                IF NOT v_tach THEN
                    SELECT COUNT(*) INTO v_so_lan
                    FROM   DHUB.C360_SYNC_LOG
                    WHERE  TRANG_THAI = 'LOI' AND LOAI = 'NEAR_REAL_TIME'
                    AND    ID > (SELECT NVL(MAX(ID), 0) FROM DHUB.C360_SYNC_LOG
                                 WHERE TRANG_THAI = 'OK' OR LOI LIKE 'Da tach%');
                    -- lần này là lần lỗi thứ 3 trở lên
                    v_tach := v_so_lan >= 2;
                END IF;

                IF NOT v_tach OR v_ma_cd.COUNT = 0 THEN
                    RAISE;
                ELSIF v_ma_cd.COUNT > 1 THEN
                    v_n := CEIL(v_ma_cd.COUNT / 2);
                ELSIF v_so_tach = 10 THEN
                    RAISE;
                ELSE
                    v_so_tach := v_so_tach + 1;
                    MERGE INTO DHUB.C360_QUEUE_LOI l
                    USING (SELECT v_ma_cd(1) AS MA_CD FROM DUAL) s
                    ON (l.MA_CD = s.MA_CD)
                    WHEN MATCHED THEN UPDATE SET
                        l.LOI = v_loi, l.SO_LAN = l.SO_LAN + 1, l.LAN_CUOI = SYSDATE
                    WHEN NOT MATCHED THEN INSERT (MA_CD, LOI) VALUES (s.MA_CD, v_loi);
                    DELETE FROM DHUB.C360_QUEUE WHERE MA_CD = v_ma_cd(1);
                    INSERT INTO DHUB.C360_SYNC_LOG (LOAI, BAT_DAU, KET_THUC, TRANG_THAI, SO_KHOA, LOI)
                    VALUES ('NEAR_REAL_TIME', v_bat_dau, SYSTIMESTAMP, 'LOI', 1, 'Da tach 1 ho so: ' || v_loi);
                END IF;
        END;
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


-- Đưa các hồ sơ đã tách trở lại Queue, chạy tay sau khi sửa xong nguyên nhân.
-- Không xóa C360_QUEUE_LOI ở đây: Near Real-time làm được hồ sơ nào thì tự xóa dòng của hồ sơ đó.
CREATE OR REPLACE PROCEDURE DHUB.C360_XEP_LAI_LOI AS
BEGIN
    INSERT INTO DHUB.C360_QUEUE (MA_CD) SELECT MA_CD FROM DHUB.C360_QUEUE_LOI;
    COMMIT;
END C360_XEP_LAI_LOI;
/

SHOW ERRORS PROCEDURE DHUB.C360_XEP_LAI_LOI


-- View 05 so ngày sinh với SYSDATE: ngày sinh ở tương lai -> NULL + cờ NGAY_SINH_LOI; qua ngày đó thì
-- hợp lệ, nhưng dòng đã nạp vào C360 không tự tính lại. DAG c360_danh_muc gọi mỗi ngày sau 0h: đưa
-- các MA_CD mà C360 đang để NULL còn view 05 đã ra ngày sinh vào Queue để Near Real-time tính lại.
CREATE OR REPLACE PROCEDURE DHUB.C360_XEP_LAI_NGAY_SINH (p_so_dong OUT NUMBER) AS
BEGIN
    INSERT INTO DHUB.C360_QUEUE (MA_CD)
    SELECT c.MA_CD
    FROM   DHUB.C360_THONG_TIN_CA_NHAN c
    CROSS  APPLY (SELECT x.NGAY_SINH FROM DHUB.V_C360_CHUAN_HOA x WHERE x.MA_CD = c.MA_CD) v
    WHERE  c.NGAY_SINH IS NULL
    AND    v.NGAY_SINH IS NOT NULL;
    p_so_dong := SQL%ROWCOUNT;
    COMMIT;
END C360_XEP_LAI_NGAY_SINH;
/

SHOW ERRORS PROCEDURE DHUB.C360_XEP_LAI_NGAY_SINH


-- Job chạy mỗi phút; lần trước chưa xong thì Oracle không mở thêm lần nữa.
BEGIN
    BEGIN
        DBMS_SCHEDULER.DROP_JOB('DHUB.JOB_C360_NEAR_REAL_TIME', force => TRUE);
    EXCEPTION
        -- ORA-27475: job chưa tồn tại (lần chạy đầu)
        WHEN OTHERS THEN
            IF SQLCODE <> -27475 THEN RAISE; END IF;
    END;
    DBMS_SCHEDULER.CREATE_JOB(
        job_name        => 'DHUB.JOB_C360_NEAR_REAL_TIME',
        job_type        => 'STORED_PROCEDURE',
        job_action      => 'DHUB.C360_NEAR_REAL_TIME',
        -- bộ lập lịch có múi giờ riêng (mặc định giờ Mỹ), không theo TZ của container -> ghi rõ giờ VN
        start_date      => SYSTIMESTAMP AT TIME ZONE 'Asia/Ho_Chi_Minh',
        repeat_interval => 'FREQ=MINUTELY;INTERVAL=1',
        enabled         => TRUE);
END;
/

EXIT;
