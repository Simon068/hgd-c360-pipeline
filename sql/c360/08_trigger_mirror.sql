-- Trigger tren Mirror: ghi MA_CD vua thay doi vao Queue (De P2 muc 5, L302).
-- Tao / cap nhat bang user DHUB:
--   docker exec -i oracle sqlplus dhub/<DST_PASSWORD>@//localhost:1521/FREEPDB1 @/opt/sql/c360/08_trigger_mirror.sql
--
-- Chi INSERT khoa, khong tinh toan gi, de khong lam cham CDC Sink.
-- Dong Queue nam CUNG transaction voi thay doi tren Mirror: Sink COMMIT thi ca hai cung hien ra,
-- Sink ROLLBACK thi ca hai cung mat -> khong co chuyen Mirror doi ma Queue khong biet.
--
-- LUU Y: TRUNCATE khong kich hoat trigger. Sau khi chay jobs.full_load (nap lai Mirror)
-- phai chay C360_FULL_LOAD de C360 dung lai theo Mirror moi.

CREATE OR REPLACE TRIGGER DHUB.TRG_MIR_NHANKHAU_QUEUE
AFTER INSERT OR UPDATE OR DELETE ON DHUB.MIR_VSS_HO_GD_NHANKHAU
FOR EACH ROW
BEGIN
    IF DELETING THEN
        INSERT INTO DHUB.C360_QUEUE (MA_CD) VALUES (:OLD.MA_CD);
    ELSE
        INSERT INTO DHUB.C360_QUEUE (MA_CD) VALUES (:NEW.MA_CD);
        -- doi MA_CD: ma cu cung phai xu ly lai, neu khong nguoi mang ma cu nam lai trong C360
        IF UPDATING AND :OLD.MA_CD <> :NEW.MA_CD THEN
            INSERT INTO DHUB.C360_QUEUE (MA_CD) VALUES (:OLD.MA_CD);
        END IF;
    END IF;
END;
/

SHOW ERRORS TRIGGER DHUB.TRG_MIR_NHANKHAU_QUEUE

EXIT;
