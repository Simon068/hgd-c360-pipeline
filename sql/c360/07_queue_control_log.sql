-- Cac bang phu tro de nap C360: Queue, Sync Control, Sync Log (De P2 muc 5, L302-306, L352).
-- Chay 1 lan bang user DHUB:
--   docker exec -i oracle sqlplus dhub/<DST_PASSWORD>@//localhost:1521/FREEPDB1 @/opt/sql/c360/07_queue_control_log.sql
--
--   C360_QUEUE        : danh sach MA_CD vua thay doi tren Mirror, cho xu ly (trigger 08 ghi vao)
--   C360_QUEUE_BATCH  : cac MA_CD cua lo dang xu ly (bang tam, moi phien thay rieng, tu xoa khi COMMIT)
--   C360_SYNC_CONTROL : dung 1 dong, de Full Load va Near Real-time khong chay chong len nhau
--   C360_SYNC_LOG     : nhat ky moi lan chay (BI nhom 3, L331)


-- Trung MA_CD la binh thuong: 1 nguoi doi 3 lan -> 3 dong. Trigger chi INSERT cho nhe (L302),
-- bo trung la viec cua procedure khi lay lo.
CREATE TABLE DHUB.C360_QUEUE (
    -- tu tang. Luu y L305: ID nho co the COMMIT SAU ID lon (xem 10_near_real_time.sql)
    ID            NUMBER GENERATED ALWAYS AS IDENTITY,
    MA_CD         VARCHAR2(30 BYTE)  NOT NULL,
    CREATED_DATE  DATE DEFAULT SYSDATE NOT NULL,
    CONSTRAINT PK_C360_QUEUE PRIMARY KEY (ID)
);


CREATE GLOBAL TEMPORARY TABLE DHUB.C360_QUEUE_BATCH (
    MA_CD         VARCHAR2(30 BYTE)  NOT NULL,
    CONSTRAINT PK_C360_QUEUE_BATCH PRIMARY KEY (MA_CD)
) ON COMMIT DELETE ROWS;


-- TAM_DUNG = 1: Full Load dang chay (hoac hong giua chung) -> Near Real-time phai dung yen.
-- Ai muon ghi C360 deu phai khoa dong nay truoc bang SELECT ... FOR UPDATE (L306).
CREATE TABLE DHUB.C360_SYNC_CONTROL (
    ID            NUMBER(1)          NOT NULL,
    TAM_DUNG      NUMBER(1)          DEFAULT 0 NOT NULL,
    CAP_NHAT_LUC  DATE               DEFAULT SYSDATE NOT NULL,
    CONSTRAINT PK_C360_SYNC_CONTROL PRIMARY KEY (ID),
    CONSTRAINT CK_C360_SYNC_CONTROL_ID CHECK (ID = 1),
    CONSTRAINT CK_C360_SYNC_CONTROL_TD CHECK (TAM_DUNG IN (0, 1))
);

INSERT INTO DHUB.C360_SYNC_CONTROL (ID) VALUES (1);
COMMIT;


CREATE TABLE DHUB.C360_SYNC_LOG (
    ID            NUMBER GENERATED ALWAYS AS IDENTITY,
    -- FULL_LOAD / NEAR_REAL_TIME (moi lo 1 dong)
    LOAI          VARCHAR2(20 BYTE)  NOT NULL,
    BAT_DAU       TIMESTAMP          NOT NULL,
    KET_THUC      TIMESTAMP          NOT NULL,
    TRANG_THAI    VARCHAR2(10 BYTE)  NOT NULL,
    -- so MA_CD khac nhau trong lo
    SO_KHOA       NUMBER,
    -- Full Load: so dong nap; Near Real-time: so dong MERGE
    SO_MERGE      NUMBER,
    SO_DELETE     NUMBER,
    LOI           VARCHAR2(2000 BYTE),
    CONSTRAINT PK_C360_SYNC_LOG PRIMARY KEY (ID),
    CONSTRAINT CK_C360_SYNC_LOG_TT CHECK (TRANG_THAI IN ('OK', 'LOI'))
);

EXIT;
