-- Trigger trên Mirror: ghi MA_CD vừa thay đổi vào Queue (Đề Phần 2 mục 5).
-- Tạo / cập nhật bằng user DHUB:
--   docker exec -i -e NLS_LANG=.AL32UTF8 oracle sqlplus dhub/<DST_PASSWORD>@//localhost:1521/FREEPDB1 @/opt/sql/c360/08_trigger_mirror.sql
--
-- Chỉ INSERT khóa, không tính toán, để không làm chậm CDC Sink.
-- Dòng Queue nằm cùng transaction với thay đổi trên Mirror: Sink COMMIT thì cả hai cùng hiện ra,
-- Sink ROLLBACK thì cả hai cùng mất.
-- TRUNCATE không kích hoạt trigger: sau jobs.full_load (nạp lại Mirror) phải chạy C360_FULL_LOAD.

CREATE OR REPLACE TRIGGER DHUB.TRG_MIR_NHANKHAU_QUEUE
AFTER INSERT OR UPDATE OR DELETE ON DHUB.MIR_VSS_HO_GD_NHANKHAU
FOR EACH ROW
BEGIN
    IF DELETING THEN
        INSERT INTO DHUB.C360_QUEUE (MA_CD) VALUES (:OLD.MA_CD);
    ELSE
        INSERT INTO DHUB.C360_QUEUE (MA_CD) VALUES (:NEW.MA_CD);
        -- đổi MA_CD: mã cũ cũng phải xử lý lại, nếu không người mang mã cũ nằm lại trong C360
        IF UPDATING AND :OLD.MA_CD <> :NEW.MA_CD THEN
            INSERT INTO DHUB.C360_QUEUE (MA_CD) VALUES (:OLD.MA_CD);
        END IF;
    END IF;
END;
/

SHOW ERRORS TRIGGER DHUB.TRG_MIR_NHANKHAU_QUEUE

EXIT;
