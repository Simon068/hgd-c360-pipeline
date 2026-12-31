-- Full Load C360: nạp lại toàn bộ bảng C360 từ view chuẩn hóa (Đề Phần 2 mục 5), và 2 bảng tổng hợp cho BI.
-- Tạo / cập nhật bằng user DHUB:
--   docker exec -i -e NLS_LANG=.AL32UTF8 oracle sqlplus dhub/<DST_PASSWORD>@//localhost:1521/FREEPDB1 @/opt/sql/c360/09_full_load.sql
-- Chạy: EXEC DHUB.C360_FULL_LOAD
--
-- Các bước:
--   1. Đọc cờ (SELECT ... FOR UPDATE) rồi đặt TAM_DUNG = 1. Lô Near Real-time / Full Load khác đang
--      giữ khóa dòng này thì lệnh đọc tự chờ đến khi lô đó COMMIT xong; từ đây Near Real-time thấy cờ và dừng.
--   2. Ghi người sắp rời C360 (Mirror không còn dòng hợp lệ) vào C360_DA_XOA, rồi TRUNCATE bảng C360:
--      TRUNCATE xong thì không còn biết trước đó có ai.
--   3. Xóa các dòng Queue đang thấy rồi mới đọc Mirror. Thứ tự này quan trọng:
--        dòng Queue đã xóa -> thay đổi của nó đã COMMIT trước lúc đọc -> chắc chắn có trong bản nạp,
--        thay đổi COMMIT sau bước xóa -> dòng Queue còn nguyên -> phút sau Near Real-time xử lý.
--      Người trong các dòng Queue này có thể vừa bị xóa sau bước 2 nên cũng ghi tạm vào C360_DA_XOA.
--   4. Xóa C360 lần nữa (bình thường 0 dòng), nạp từ view 05, COMMIT.
--      Lý do: hai Full Load chạy chồng, lần kia gỡ cờ sau khi nạp xong, lần này TRUNCATE sau đó thì
--      Near Real-time có thể ghi vài dòng trước khi lần này khóa được Sync Control.
--      Hồ sơ hỏng không làm hỏng cả lần nạp: LOG ERRORS bỏ qua, chuyển sang C360_QUEUE_LOI (đối soát báo LECH).
--      Quá 1000 hồ sơ hỏng thì là lỗi chung, dừng và báo lỗi.
--   5. Tính lại bảng tổng hợp, ghi vào C360_DA_XOA người rời Mirror giữa bước 3 và lúc bước 4 đọc Mirror,
--      bỏ khỏi C360_DA_XOA những người có trên C360, gỡ cờ, COMMIT.
--      Phải COMMIT ở bước 4 trước: Oracle không cho đọc bảng vừa INSERT APPEND trong cùng transaction (ORA-12838).
--      Cờ vẫn = 1 giữa 2 lần COMMIT nên Near Real-time chưa chạy.
--
-- Hỏng sau TRUNCATE: Queue được ROLLBACK, cờ đặt lại = 1 (C360 đang trống, cho Near Real-time chạy
-- sẽ ra bảng thiếu người) -> sửa lỗi rồi chạy lại C360_FULL_LOAD.
-- Hỏng trước TRUNCATE: chỉ gỡ cờ nếu lúc bắt đầu cờ = 0. Cờ đã = 1 từ trước nghĩa là Full Load khác
-- đang chạy hoặc lần trước hỏng sau TRUNCATE, gỡ cờ thì Near Real-time chạy lúc bảng đang trống.


-- Mỗi người trên C360 thuộc ô nào của 2 bảng tổng hợp. Full Load, Near Real-time và đối soát cùng dùng view này.
-- Tuổi = năm của NGAY_TINH - 4 ký tự đầu NGAY_SINH (cột có thể chỉ có YYYY hoặc YYYYMM). Không dùng SYSDATE:
-- Near Real-time trừ ô cũ cộng ô mới, năm tính tuổi phải giống lúc ô cũ được cộng vào.
-- Quy ước dữ liệu giả lập (generator/citizens.py): GIOI_TINH '1' nam, '0' nữ; IS_ALIVE '1' còn sống.
-- LOAI_GIAY_TO: CO_DINH_DANH (có 12 số chuẩn), CHI_CMND_9_SO, TRONG (còn lại).
CREATE OR REPLACE VIEW DHUB.V_C360_TH_KHOA AS
SELECT c.MA_CD,
       NVL(c.MA_TINH, '-') AS MA_TINH,
       NVL(c.MA_XA, '-')   AS MA_XA,
       CASE WHEN c.NGAY_SINH IS NULL THEN 'Khong ro'
            WHEN s.NAM - TO_NUMBER(SUBSTR(c.NGAY_SINH, 1, 4)) >= 80 THEN '80+'
            ELSE TO_CHAR(10 * FLOOR(GREATEST(s.NAM - TO_NUMBER(SUBSTR(c.NGAY_SINH, 1, 4)), 0) / 10))
                 || '-' ||
                 TO_CHAR(10 * FLOOR(GREATEST(s.NAM - TO_NUMBER(SUBSTR(c.NGAY_SINH, 1, 4)), 0) / 10) + 9)
       END AS NHOM_TUOI,
       CASE c.GIOI_TINH WHEN '1' THEN 'Nam' WHEN '0' THEN 'Nu' ELSE 'Khong ro' END AS GIOI_TINH,
       CASE c.IS_ALIVE WHEN '1' THEN 'Con song' WHEN '0' THEN 'Da mat' ELSE 'Khong ro' END AS TINH_TRANG_SONG,
       CASE WHEN c.SO_DINH_DANH IS NOT NULL THEN 'CO_DINH_DANH'
            WHEN REGEXP_LIKE(REGEXP_REPLACE(c.SO_CMTND_GOC, '[^[:alnum:]]', ''), '^[0-9]{9}$') THEN 'CHI_CMND_9_SO'
            ELSE 'TRONG'
       END AS LOAI_GIAY_TO,
       NVL(c.DQ_FLAGS, '-') AS DQ_FLAGS
FROM   DHUB.C360_THONG_TIN_CA_NHAN c
CROSS  JOIN (SELECT EXTRACT(YEAR FROM NGAY_TINH) AS NAM FROM DHUB.C360_SYNC_CONTROL WHERE ID = 1) s;

SHOW ERRORS VIEW DHUB.V_C360_TH_KHOA


-- Tính lại 2 bảng tổng hợp từ C360. Không COMMIT: nơi gọi phải đang giữ khóa Sync Control.
CREATE OR REPLACE PROCEDURE DHUB.C360_TONG_HOP_LAI AS
BEGIN
    DELETE FROM DHUB.C360_TH_DAN_CU;
    INSERT INTO DHUB.C360_TH_DAN_CU
           (MA_TINH, MA_XA, NHOM_TUOI, GIOI_TINH, TINH_TRANG_SONG, LOAI_GIAY_TO, SO_NGUOI)
    SELECT MA_TINH, MA_XA, NHOM_TUOI, GIOI_TINH, TINH_TRANG_SONG, LOAI_GIAY_TO, COUNT(*)
    FROM   DHUB.V_C360_TH_KHOA
    GROUP  BY MA_TINH, MA_XA, NHOM_TUOI, GIOI_TINH, TINH_TRANG_SONG, LOAI_GIAY_TO;

    DELETE FROM DHUB.C360_TH_DQ;
    INSERT INTO DHUB.C360_TH_DQ (MA_TINH, DQ_FLAGS, SO_NGUOI)
    SELECT MA_TINH, DQ_FLAGS, COUNT(*)
    FROM   DHUB.V_C360_TH_KHOA
    GROUP  BY MA_TINH, DQ_FLAGS;
END C360_TONG_HOP_LAI;
/

SHOW ERRORS PROCEDURE DHUB.C360_TONG_HOP_LAI


CREATE OR REPLACE PROCEDURE DHUB.C360_FULL_LOAD AS
    v_bat_dau      TIMESTAMP := SYSTIMESTAMP;
    v_co_truoc     NUMBER;
    v_da_truncate  BOOLEAN   := FALSE;
    v_tam_dung     NUMBER;
    v_so_dong      NUMBER;
    v_so_loi       NUMBER;
    v_loi          VARCHAR2(2000);
    TYPE t_ma_cd IS TABLE OF VARCHAR2(30);
    v_ma_queue     t_ma_cd;
BEGIN
    SELECT TAM_DUNG INTO v_co_truoc FROM DHUB.C360_SYNC_CONTROL WHERE ID = 1 FOR UPDATE;
    UPDATE DHUB.C360_SYNC_CONTROL SET TAM_DUNG = 1, CAP_NHAT_LUC = SYSDATE WHERE ID = 1;
    DELETE FROM DHUB.C360_NAP_LOI;
    COMMIT;

    INSERT INTO DHUB.C360_DA_XOA (MA_CD, ID, SYNC_DATE)
    SELECT c.MA_CD, c.ID, SYSDATE
    FROM   DHUB.C360_THONG_TIN_CA_NHAN c
    WHERE  NOT EXISTS (SELECT 1 FROM DHUB.V_C360_NHANKHAU_HOP_LE v WHERE v.MA_CD = c.MA_CD)
    AND    NOT EXISTS (SELECT 1 FROM DHUB.C360_DA_XOA d WHERE d.MA_CD = c.MA_CD);
    EXECUTE IMMEDIATE 'TRUNCATE TABLE DHUB.C360_THONG_TIN_CA_NHAN';
    v_da_truncate := TRUE;

    -- TRUNCATE tự COMMIT nên phải khóa lại, chặn 2 Full Load chạy cùng lúc
    SELECT TAM_DUNG INTO v_tam_dung FROM DHUB.C360_SYNC_CONTROL WHERE ID = 1 FOR UPDATE;

    DELETE FROM DHUB.C360_QUEUE RETURNING MA_CD BULK COLLECT INTO v_ma_queue;
    FORALL i IN 1 .. v_ma_queue.COUNT
        MERGE INTO DHUB.C360_DA_XOA d
        USING (SELECT v_ma_queue(i) AS MA_CD FROM DUAL) s
        ON (d.MA_CD = s.MA_CD)
        WHEN NOT MATCHED THEN INSERT (MA_CD, SYNC_DATE) VALUES (s.MA_CD, SYSDATE);
    -- nạp lại toàn bộ nên hồ sơ lỗi đã tách cũng được tính lại
    DELETE FROM DHUB.C360_QUEUE_LOI;
    DELETE FROM DHUB.C360_THONG_TIN_CA_NHAN;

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
    FROM DHUB.V_C360_CHUAN_HOA
    LOG ERRORS INTO DHUB.C360_NAP_LOI ('FULL_LOAD') REJECT LIMIT 1000;
    v_so_dong := SQL%ROWCOUNT;

    INSERT INTO DHUB.C360_QUEUE_LOI (MA_CD, LOI)
    SELECT MA_CD, MIN(ORA_ERR_MESG$) FROM DHUB.C360_NAP_LOI GROUP BY MA_CD;
    v_so_loi := SQL%ROWCOUNT;
    COMMIT;

    SELECT TAM_DUNG INTO v_tam_dung FROM DHUB.C360_SYNC_CONTROL WHERE ID = 1 FOR UPDATE;
    UPDATE DHUB.C360_SYNC_CONTROL
    SET    TAM_DUNG = 0, CAP_NHAT_LUC = SYSDATE, NGAY_TINH = TRUNC(CAST(v_bat_dau AS DATE))
    WHERE  ID = 1;
    DHUB.C360_TONG_HOP_LAI;
    -- Người bị xóa sau bước 3 mà trước lúc bước 4 đọc Mirror: không có trên bản nạp, Near Real-time cũng không
    -- thấy trên C360 nên không ghi. Dòng Queue của lần xóa đó chắc chắn còn, lấy từ đây. Trong đó có thể có
    -- người chưa từng lên C360 (vừa thêm đã bị loại): API 4 báo 'D' cho mã lạ, bên nhận không có gì để xóa.
    INSERT INTO DHUB.C360_DA_XOA (MA_CD, SYNC_DATE)
    SELECT q.MA_CD, SYSDATE
    FROM  (SELECT DISTINCT MA_CD FROM DHUB.C360_QUEUE) q
    WHERE  NOT EXISTS (SELECT 1 FROM DHUB.C360_THONG_TIN_CA_NHAN c WHERE c.MA_CD = q.MA_CD)
    AND    NOT EXISTS (SELECT 1 FROM DHUB.C360_DA_XOA d WHERE d.MA_CD = q.MA_CD)
    AND    NOT EXISTS (SELECT /*+ NO_UNNEST */ 1 FROM DHUB.V_C360_NHANKHAU_HOP_LE v WHERE v.MA_CD = q.MA_CD);
    DELETE FROM DHUB.C360_DA_XOA d
    WHERE  EXISTS (SELECT 1 FROM DHUB.C360_THONG_TIN_CA_NHAN c WHERE c.MA_CD = d.MA_CD)
    OR     EXISTS (SELECT 1 FROM DHUB.C360_QUEUE_LOI l WHERE l.MA_CD = d.MA_CD);

    INSERT INTO DHUB.C360_SYNC_LOG (LOAI, BAT_DAU, KET_THUC, TRANG_THAI, SO_KHOA, SO_MERGE, SO_DELETE, LOI)
    VALUES ('FULL_LOAD', v_bat_dau, SYSTIMESTAMP, 'OK', v_so_dong + v_so_loi, v_so_dong, 0,
            CASE WHEN v_so_loi > 0 THEN v_so_loi || ' ho so loi, xem C360_QUEUE_LOI' END);
    COMMIT;
EXCEPTION
    WHEN OTHERS THEN
        v_loi := SUBSTR(SQLERRM, 1, 2000);
        ROLLBACK;
        IF v_da_truncate THEN
            UPDATE DHUB.C360_SYNC_CONTROL SET TAM_DUNG = 1, CAP_NHAT_LUC = SYSDATE WHERE ID = 1;
        ELSIF v_co_truoc = 0 THEN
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
