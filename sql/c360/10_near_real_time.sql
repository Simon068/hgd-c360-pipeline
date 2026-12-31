-- Near Real-time C360: mỗi phút lấy các MA_CD trong Queue, tính lại qua view 05 (Đề Phần 2 mục 5).
-- Tạo / cập nhật bằng user DHUB (chạy lại file sẽ tạo lại job):
--   docker exec -i -e NLS_LANG=.AL32UTF8 oracle sqlplus dhub/<DST_PASSWORD>@//localhost:1521/FREEPDB1 @/opt/sql/c360/10_near_real_time.sql
-- Chạy tay: EXEC DHUB.C360_NEAR_REAL_TIME
-- Tạm dừng job: EXEC DBMS_SCHEDULER.DISABLE('DHUB.JOB_C360_NEAR_REAL_TIME')
--
-- Mỗi lô (tối đa p_co_lo dòng Queue) là 1 transaction:
--   khóa Sync Control -> lấy + xóa dòng Queue -> MERGE người còn hợp lệ -> DELETE người không còn (ghi vào
--   C360_DA_XOA cho API 4) -> trừ ô cũ, cộng ô mới của bảng tổng hợp -> COMMIT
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
    v_ma_xoa    SYS.ODCIVARCHAR2LIST;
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

            -- Ô tổng hợp của từng người trước khi đổi. Hint ở các câu của lô để luôn tìm theo từng MA_CD qua
            -- khóa chính (USE_NL chưa đủ, phải có INDEX), không phụ thuộc thống kê của C360: Oracle chọn quét cả bảng thì mỗi lô chậm theo số người.
            INSERT INTO DHUB.C360_TH_BATCH
            SELECT /*+ LEADING(b) USE_NL(k) NO_MERGE(k) PUSH_PRED(k) INDEX(k.c PK_C360_THONG_TIN_CA_NHAN) */
                   k.MA_TINH, k.MA_XA, k.NHOM_TUOI, k.GIOI_TINH, k.TINH_TRANG_SONG, k.LOAI_GIAY_TO, k.DQ_FLAGS, -1
            FROM   DHUB.C360_QUEUE_BATCH b
            JOIN   DHUB.V_C360_TH_KHOA k ON k.MA_CD = b.MA_CD;

            -- Hint ép hỏi view theo từng MA_CD của lô (đi index của Mirror). Không có hint thì Oracle quét cả
            -- Mirror: bộ lọc của view 04 dùng NVL / UPPER / TRIM nên nó đoán chỉ còn vài dòng, tưởng quét là rẻ.
            -- CROSS APPLY hay "WHERE MA_CD IN (SELECT ...)" đều không tránh được.
            MERGE /*+ LEADING(s) USE_NL(c) INDEX(c PK_C360_THONG_TIN_CA_NHAN) */ INTO DHUB.C360_THONG_TIN_CA_NHAN c
            USING (
                SELECT /*+ LEADING(b) USE_NL(v) NO_MERGE(v) PUSH_PRED(v) */ v.*
                FROM   DHUB.C360_QUEUE_BATCH b
                JOIN   DHUB.V_C360_CHUAN_HOA v ON v.MA_CD = b.MA_CD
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
            -- Bỏ người đang có trên C360 khỏi C360_DA_XOA trước (người vừa quay lại), rồi mới ghi người sắp xóa.
            -- Người đã xóa từ trước mà Mirror đổi tiếp (vẫn không hợp lệ) thì giữ nguyên dòng cũ.
            -- Đi từ lô rồi hỏi C360 và view theo từng MA_CD. Viết "C360 WHERE MA_CD IN (...)" thì mỗi lô quét
            -- cả bảng C360: 7,7 triệu người mất hơn 60 giây một lô.
            DELETE FROM DHUB.C360_DA_XOA
            WHERE  MA_CD IN (SELECT /*+ LEADING(b) USE_NL(c) INDEX(c PK_C360_THONG_TIN_CA_NHAN) */ b.MA_CD
                             FROM   DHUB.C360_QUEUE_BATCH b
                             JOIN DHUB.C360_THONG_TIN_CA_NHAN c ON c.MA_CD = b.MA_CD);
            INSERT INTO DHUB.C360_DA_XOA (MA_CD, ID, SYNC_DATE)
            SELECT /*+ LEADING(b) USE_NL(c) INDEX(c PK_C360_THONG_TIN_CA_NHAN) */ c.MA_CD, c.ID, SYSDATE
            FROM   DHUB.C360_QUEUE_BATCH b
            JOIN   DHUB.C360_THONG_TIN_CA_NHAN c ON c.MA_CD = b.MA_CD
            WHERE  NOT EXISTS (SELECT /*+ NO_UNNEST */ 1 FROM DHUB.V_C360_NHANKHAU_HOP_LE v
                               WHERE v.MA_CD = b.MA_CD);
            -- lấy danh sách ra trước rồi xóa từng mã: DELETE ... IN (SELECT ...) để Oracle tự chọn đi index hay không
            SELECT b.MA_CD BULK COLLECT INTO v_ma_xoa
            FROM   DHUB.C360_QUEUE_BATCH b
            JOIN   DHUB.C360_DA_XOA d ON d.MA_CD = b.MA_CD;
            FORALL i IN 1 .. v_ma_xoa.COUNT
                DELETE /*+ INDEX(c PK_C360_THONG_TIN_CA_NHAN) */ FROM DHUB.C360_THONG_TIN_CA_NHAN c WHERE c.MA_CD = v_ma_xoa(i);
            v_so_delete := SQL%ROWCOUNT;

            -- cộng ô mới, rồi áp phần chênh vào 2 bảng tổng hợp; ô về 0 thì bỏ
            INSERT INTO DHUB.C360_TH_BATCH
            SELECT /*+ LEADING(b) USE_NL(k) NO_MERGE(k) PUSH_PRED(k) INDEX(k.c PK_C360_THONG_TIN_CA_NHAN) */
                   k.MA_TINH, k.MA_XA, k.NHOM_TUOI, k.GIOI_TINH, k.TINH_TRANG_SONG, k.LOAI_GIAY_TO, k.DQ_FLAGS, 1
            FROM   DHUB.C360_QUEUE_BATCH b
            JOIN   DHUB.V_C360_TH_KHOA k ON k.MA_CD = b.MA_CD;

            MERGE INTO DHUB.C360_TH_DAN_CU t
            USING (SELECT MA_TINH, MA_XA, NHOM_TUOI, GIOI_TINH, TINH_TRANG_SONG, LOAI_GIAY_TO, SUM(SL) AS SL
                   FROM   DHUB.C360_TH_BATCH
                   GROUP  BY MA_TINH, MA_XA, NHOM_TUOI, GIOI_TINH, TINH_TRANG_SONG, LOAI_GIAY_TO
                   HAVING SUM(SL) <> 0) s
            ON (t.MA_TINH = s.MA_TINH AND t.MA_XA = s.MA_XA AND t.NHOM_TUOI = s.NHOM_TUOI
                AND t.GIOI_TINH = s.GIOI_TINH AND t.TINH_TRANG_SONG = s.TINH_TRANG_SONG
                AND t.LOAI_GIAY_TO = s.LOAI_GIAY_TO)
            WHEN MATCHED THEN UPDATE SET t.SO_NGUOI = t.SO_NGUOI + s.SL DELETE WHERE t.SO_NGUOI = 0
            WHEN NOT MATCHED THEN INSERT
                (MA_TINH, MA_XA, NHOM_TUOI, GIOI_TINH, TINH_TRANG_SONG, LOAI_GIAY_TO, SO_NGUOI)
            VALUES (s.MA_TINH, s.MA_XA, s.NHOM_TUOI, s.GIOI_TINH, s.TINH_TRANG_SONG, s.LOAI_GIAY_TO, s.SL);

            MERGE INTO DHUB.C360_TH_DQ t
            USING (SELECT MA_TINH, DQ_FLAGS, SUM(SL) AS SL
                   FROM   DHUB.C360_TH_BATCH
                   GROUP  BY MA_TINH, DQ_FLAGS
                   HAVING SUM(SL) <> 0) s
            ON (t.MA_TINH = s.MA_TINH AND t.DQ_FLAGS = s.DQ_FLAGS)
            WHEN MATCHED THEN UPDATE SET t.SO_NGUOI = t.SO_NGUOI + s.SL DELETE WHERE t.SO_NGUOI = 0
            WHEN NOT MATCHED THEN INSERT (MA_TINH, DQ_FLAGS, SO_NGUOI) VALUES (s.MA_TINH, s.DQ_FLAGS, s.SL);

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


-- Ba quy tắc phụ thuộc hôm nay là ngày nào, dòng đã nạp vào C360 không tự tính lại khi sang ngày mới.
-- DAG c360_danh_muc gọi mỗi ngày sau 0h, xét từ NGAY_TINH (lần tính trước) đến hôm nay nên lỡ vài ngày vẫn đủ:
--   ngày sinh ở tương lai (view 05)   : đến ngày thì hợp lệ -> đưa vào Queue
--   MODIFY_DATE ở tương lai (view 04) : đến ngày thì được xét lại dòng mới nhất -> đưa vào Queue.
--                                       Kèm cả dòng vừa sửa trong ngày: tính lại ra kết quả cũ, không sai
--   nhóm tuổi của bảng tổng hợp       : sang năm mới thì tính lại cả bảng
CREATE OR REPLACE PROCEDURE DHUB.C360_XEP_LAI_THEO_NGAY (p_so_dong OUT NUMBER) AS
    v_tam_dung   NUMBER;
    v_ngay_tinh  DATE;
    v_hom_nay    DATE := TRUNC(SYSDATE);
BEGIN
    SELECT TAM_DUNG, NGAY_TINH INTO v_tam_dung, v_ngay_tinh
    FROM   DHUB.C360_SYNC_CONTROL WHERE ID = 1 FOR UPDATE;
    -- Full Load đang chạy / phải chạy lại: nó tính lại hết và tự ghi NGAY_TINH
    IF v_tam_dung = 1 THEN
        ROLLBACK;
        p_so_dong := 0;
        RETURN;
    END IF;

    INSERT INTO DHUB.C360_QUEUE (MA_CD)
    SELECT /*+ LEADING(c) USE_NL(v) NO_MERGE(v) PUSH_PRED(v) */ c.MA_CD
    FROM   DHUB.C360_THONG_TIN_CA_NHAN c
    JOIN   DHUB.V_C360_CHUAN_HOA v ON v.MA_CD = c.MA_CD
    WHERE  c.NGAY_SINH IS NULL
    -- chỉ năm từ lần tính trước đến nay mới có thể vừa hợp lệ; không lọc thì hỏi view cho mọi ngày sinh lỗi
    AND    SUBSTR(TO_CHAR(c.NGAY_SINH_GOC), 1, 4) BETWEEN TO_CHAR(v_ngay_tinh, 'YYYY') AND TO_CHAR(v_hom_nay, 'YYYY')
    AND    v.NGAY_SINH IS NOT NULL;
    p_so_dong := SQL%ROWCOUNT;

    INSERT INTO DHUB.C360_QUEUE (MA_CD)
    SELECT DISTINCT MA_CD
    FROM   DHUB.MIR_VSS_HO_GD_NHANKHAU
    WHERE  MODIFY_DATE >= v_ngay_tinh + 1
    AND    MODIFY_DATE <  v_hom_nay + 1;
    p_so_dong := p_so_dong + SQL%ROWCOUNT;

    UPDATE DHUB.C360_SYNC_CONTROL SET NGAY_TINH = v_hom_nay WHERE ID = 1;
    IF TO_CHAR(v_ngay_tinh, 'YYYY') <> TO_CHAR(v_hom_nay, 'YYYY') THEN
        DHUB.C360_TONG_HOP_LAI;
    END IF;
    COMMIT;
END C360_XEP_LAI_THEO_NGAY;
/

SHOW ERRORS PROCEDURE DHUB.C360_XEP_LAI_THEO_NGAY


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
