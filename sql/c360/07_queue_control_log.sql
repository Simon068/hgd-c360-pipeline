-- Các bảng phụ trợ để nạp C360: Queue, Sync Control, Sync Log (Đề Phần 2 mục 5), bảng tổng hợp cho BI,
-- danh sách người đã rời C360 cho API 4.
-- Chạy 1 lần bằng user DHUB:
--   docker exec -i -e NLS_LANG=.AL32UTF8 oracle sqlplus dhub/<DST_PASSWORD>@//localhost:1521/FREEPDB1 @/opt/sql/c360/07_queue_control_log.sql
--
--   C360_QUEUE        : MA_CD vừa thay đổi trên Mirror, chờ xử lý (trigger 08 ghi vào)
--   C360_QUEUE_BATCH  : MA_CD của lô đang xử lý (bảng tạm, mỗi phiên thấy riêng, tự xóa khi COMMIT)
--   C360_QUEUE_LOI    : MA_CD ghi C360 bị lỗi nhiều lần, đã tách khỏi Queue để không chặn người khác
--   C360_SYNC_CONTROL : đúng 1 dòng, để Full Load và Near Real-time không chạy chồng lên nhau
--   C360_SYNC_LOG     : nhật ký mỗi lần chạy (BI nhóm 3)
--   C360_NAP_LOI      : hồ sơ không nạp được trong lần Full Load C360 gần nhất
--   C360_DA_XOA       : người từng có trên C360 nay không còn (API 4 trả THAO_TAC = 'D')
--   C360_TH_DAN_CU, C360_TH_DQ : số đếm có sẵn cho BI, cập nhật cùng transaction với C360
--   C360_TH_BATCH     : phần cộng / trừ của lô đang xử lý vào 2 bảng tổng hợp (bảng tạm)


-- Trùng MA_CD là bình thường (1 người đổi 3 lần -> 3 dòng): trigger chỉ INSERT,
-- bỏ trùng là việc của procedure khi lấy lô.
CREATE TABLE DHUB.C360_QUEUE (
    -- tự tăng; ID nhỏ có thể COMMIT sau ID lớn (xem 10_near_real_time.sql)
    ID            NUMBER GENERATED ALWAYS AS IDENTITY,
    MA_CD         VARCHAR2(30 BYTE)  NOT NULL,
    CREATED_DATE  DATE DEFAULT SYSDATE NOT NULL,
    CONSTRAINT PK_C360_QUEUE PRIMARY KEY (ID)
);


CREATE GLOBAL TEMPORARY TABLE DHUB.C360_QUEUE_BATCH (
    MA_CD         VARCHAR2(30 BYTE)  NOT NULL,
    CONSTRAINT PK_C360_QUEUE_BATCH PRIMARY KEY (MA_CD)
) ON COMMIT DELETE ROWS;


-- Mỗi MA_CD 1 dòng, còn dòng nghĩa là người đó trên C360 chưa được cập nhật (đối soát báo LECH).
-- Dòng tự mất khi MA_CD đó được xử lý thành công. Sửa xong nguyên nhân thì EXEC DHUB.C360_XEP_LAI_LOI.
CREATE TABLE DHUB.C360_QUEUE_LOI (
    MA_CD         VARCHAR2(30 BYTE)  NOT NULL,
    LOI           VARCHAR2(2000 BYTE),
    -- số lần bị tách
    SO_LAN        NUMBER             DEFAULT 1 NOT NULL,
    LAN_DAU       DATE               DEFAULT SYSDATE NOT NULL,
    LAN_CUOI      DATE               DEFAULT SYSDATE NOT NULL,
    CONSTRAINT PK_C360_QUEUE_LOI PRIMARY KEY (MA_CD)
);


-- TAM_DUNG = 1: Full Load đang chạy (hoặc hỏng giữa chừng), Near Real-time phải đứng yên.
-- Ai ghi C360 cũng phải khóa dòng này trước bằng SELECT ... FOR UPDATE.
CREATE TABLE DHUB.C360_SYNC_CONTROL (
    ID            NUMBER(1)          NOT NULL,
    TAM_DUNG      NUMBER(1)          DEFAULT 0 NOT NULL,
    -- ngày gần nhất đã tính lại các quy tắc phụ thuộc hôm nay (ngày sinh / ngày sửa ở tương lai, nhóm tuổi).
    -- Nhóm tuổi trong C360_TH_DAN_CU tính theo năm của ngày này.
    NGAY_TINH     DATE               DEFAULT TRUNC(SYSDATE) NOT NULL,
    CAP_NHAT_LUC  DATE               DEFAULT SYSDATE NOT NULL,
    CONSTRAINT PK_C360_SYNC_CONTROL PRIMARY KEY (ID),
    CONSTRAINT CK_C360_SYNC_CONTROL_ID CHECK (ID = 1),
    CONSTRAINT CK_C360_SYNC_CONTROL_TD CHECK (TAM_DUNG IN (0, 1))
);

INSERT INTO DHUB.C360_SYNC_CONTROL (ID) VALUES (1);
COMMIT;


CREATE TABLE DHUB.C360_SYNC_LOG (
    ID            NUMBER GENERATED ALWAYS AS IDENTITY,
    -- FULL_LOAD / NEAR_REAL_TIME (mỗi lô 1 dòng)
    LOAI          VARCHAR2(20 BYTE)  NOT NULL,
    BAT_DAU       TIMESTAMP          NOT NULL,
    KET_THUC      TIMESTAMP          NOT NULL,
    TRANG_THAI    VARCHAR2(10 BYTE)  NOT NULL,
    -- số MA_CD khác nhau trong lô
    SO_KHOA       NUMBER,
    -- Full Load: số dòng nạp; Near Real-time: số dòng MERGE
    SO_MERGE      NUMBER,
    SO_DELETE     NUMBER,
    LOI           VARCHAR2(2000 BYTE),
    CONSTRAINT PK_C360_SYNC_LOG PRIMARY KEY (ID),
    CONSTRAINT CK_C360_SYNC_LOG_TT CHECK (TRANG_THAI IN ('OK', 'LOI'))
);


-- Bảng nhận lỗi của LOG ERRORS trong 09_full_load.sql: tên các cột ORA_ERR_* do Oracle quy định.
CREATE TABLE DHUB.C360_NAP_LOI (
    ORA_ERR_NUMBER$  NUMBER,
    ORA_ERR_MESG$    VARCHAR2(2000 BYTE),
    ORA_ERR_ROWID$   UROWID,
    ORA_ERR_OPTYP$   VARCHAR2(2 BYTE),
    ORA_ERR_TAG$     VARCHAR2(2000 BYTE),
    MA_CD            VARCHAR2(4000 BYTE)
);


-- Mỗi người đang có trên C360 không nằm trong bảng này; quay lại C360 thì dòng bị xóa.
CREATE TABLE DHUB.C360_DA_XOA (
    MA_CD         VARCHAR2(30 BYTE)  NOT NULL,
    -- ID của dòng C360 trước khi xóa, cùng SYNC_DATE làm con trỏ API 4 như bảng C360
    ID            VARCHAR2(40 BYTE),
    SYNC_DATE     DATE               NOT NULL,
    CONSTRAINT PK_C360_DA_XOA PRIMARY KEY (MA_CD)
);


-- Số đếm cho dashboard: đếm lại C360 mỗi lần mở mất hàng chục giây ở vài triệu người.
-- '-' = C360 để NULL (khóa chính không nhận NULL).
CREATE TABLE DHUB.C360_TH_DAN_CU (
    MA_TINH          VARCHAR2(3 BYTE)   NOT NULL,
    MA_XA            VARCHAR2(5 BYTE)   NOT NULL,
    NHOM_TUOI        VARCHAR2(10 BYTE)  NOT NULL,
    GIOI_TINH        VARCHAR2(10 BYTE)  NOT NULL,
    TINH_TRANG_SONG  VARCHAR2(10 BYTE)  NOT NULL,
    LOAI_GIAY_TO     VARCHAR2(15 BYTE)  NOT NULL,
    SO_NGUOI         NUMBER             NOT NULL,
    CONSTRAINT PK_C360_TH_DAN_CU
        PRIMARY KEY (MA_TINH, MA_XA, NHOM_TUOI, GIOI_TINH, TINH_TRANG_SONG, LOAI_GIAY_TO)
);

-- DQ_FLAGS giữ nguyên chuỗi cờ của C360 ('-' = sạch), view BI tách thành từng cờ
CREATE TABLE DHUB.C360_TH_DQ (
    MA_TINH       VARCHAR2(3 BYTE)     NOT NULL,
    DQ_FLAGS      VARCHAR2(1000 BYTE)  NOT NULL,
    SO_NGUOI      NUMBER               NOT NULL,
    CONSTRAINT PK_C360_TH_DQ PRIMARY KEY (MA_TINH, DQ_FLAGS)
);

CREATE GLOBAL TEMPORARY TABLE DHUB.C360_TH_BATCH (
    MA_TINH          VARCHAR2(3 BYTE)     NOT NULL,
    MA_XA            VARCHAR2(5 BYTE)     NOT NULL,
    NHOM_TUOI        VARCHAR2(10 BYTE)    NOT NULL,
    GIOI_TINH        VARCHAR2(10 BYTE)    NOT NULL,
    TINH_TRANG_SONG  VARCHAR2(10 BYTE)    NOT NULL,
    LOAI_GIAY_TO     VARCHAR2(15 BYTE)    NOT NULL,
    DQ_FLAGS         VARCHAR2(1000 BYTE)  NOT NULL,
    -- -1: giá trị cũ của 1 người, +1: giá trị mới
    SL               NUMBER               NOT NULL
) ON COMMIT DELETE ROWS;

EXIT;
