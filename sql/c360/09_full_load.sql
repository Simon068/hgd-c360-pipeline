-- Full Load C360: nạp lại toàn bộ bảng C360 từ view chuẩn hóa (Đề Phần 2 mục 5).
-- Tạo / cập nhật bằng user DHUB:
--   docker exec -i -e NLS_LANG=.AL32UTF8 oracle sqlplus dhub/<DST_PASSWORD>@//localhost:1521/FREEPDB1 @/opt/sql/c360/09_full_load.sql
-- Chạy: EXEC DHUB.C360_FULL_LOAD
--
-- Các bước:
--   1. Đọc cờ (SELECT ... FOR UPDATE) rồi đặt TAM_DUNG = 1. Lô Near Real-time / Full Load khác đang
--      giữ khóa dòng này thì lệnh đọc tự chờ đến khi lô đó COMMIT xong; từ đây Near Real-time thấy cờ và dừng.
--   2. TRUNCATE bảng C360.
--   3. Xóa các dòng Queue đang thấy rồi mới đọc Mirror. Thứ tự này quan trọng:
--        dòng Queue đã xóa -> thay đổi của nó đã COMMIT trước lúc đọc -> chắc chắn có trong bản nạp,
--        thay đổi COMMIT sau bước xóa -> dòng Queue còn nguyên -> phút sau Near Real-time xử lý.
--   4. Xóa C360 lần nữa (bình thường 0 dòng), nạp từ view 05, gỡ cờ, COMMIT một lần.
--      Lý do: hai Full Load chạy chồng, lần kia gỡ cờ sau khi nạp xong, lần này TRUNCATE sau đó thì
--      Near Real-time có thể ghi vài dòng trước khi lần này khóa được Sync Control.
--
-- Hỏng sau TRUNCATE: Queue được ROLLBACK, cờ đặt lại = 1 (C360 đang trống, cho Near Real-time chạy
-- sẽ ra bảng thiếu người) -> sửa lỗi rồi chạy lại C360_FULL_LOAD.
-- Hỏng trước TRUNCATE: chỉ gỡ cờ nếu lúc bắt đầu cờ = 0. Cờ đã = 1 từ trước nghĩa là Full Load khác
-- đang chạy hoặc lần trước hỏng sau TRUNCATE, gỡ cờ thì Near Real-time chạy lúc bảng đang trống.

CREATE OR REPLACE PROCEDURE DHUB.C360_FULL_LOAD AS
    v_bat_dau      TIMESTAMP := SYSTIMESTAMP;
    v_co_truoc     NUMBER;
    v_da_truncate  BOOLEAN   := FALSE;
    v_tam_dung     NUMBER;
    v_so_dong      NUMBER;
    v_loi          VARCHAR2(2000);
BEGIN
    SELECT TAM_DUNG INTO v_co_truoc FROM DHUB.C360_SYNC_CONTROL WHERE ID = 1 FOR UPDATE;
    UPDATE DHUB.C360_SYNC_CONTROL SET TAM_DUNG = 1, CAP_NHAT_LUC = SYSDATE WHERE ID = 1;
    COMMIT;

    EXECUTE IMMEDIATE 'TRUNCATE TABLE DHUB.C360_THONG_TIN_CA_NHAN';
    v_da_truncate := TRUE;

    -- TRUNCATE tự COMMIT nên phải khóa lại, chặn 2 Full Load chạy cùng lúc
    SELECT TAM_DUNG INTO v_tam_dung FROM DHUB.C360_SYNC_CONTROL WHERE ID = 1 FOR UPDATE;

    DELETE FROM DHUB.C360_QUEUE;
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
