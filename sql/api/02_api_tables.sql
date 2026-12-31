-- Bảng API key và nhật ký tra cứu (Đề Phần 3 mục 3, Bảo mật & Audit Log).
-- Chạy 1 lần bằng user DHUB, sau 00_api_user.sql (tham số 1 = API_USER trong docker/.env):
--   docker exec -i -e NLS_LANG=.AL32UTF8 oracle sqlplus dhub/<DST_PASSWORD>@//localhost:1521/FREEPDB1 @/opt/sql/api/02_api_tables.sql <API_USER>
-- Đăng ký key: python -m api.dang_ky_key (key gốc nằm trong docker/.env, DB chỉ lưu mã băm).
SET VERIFY OFF

-- Mỗi dòng 1 key. Scope = tên API được phép gọi: tra_cuu (API 1), tra_cuu_lo (API 2),
-- tim_kiem (API 3), thay_doi (API 4).
CREATE TABLE DHUB.API_KEY (
    ID            NUMBER GENERATED ALWAYS AS IDENTITY,
    -- tên hệ thống dùng key, vd 'demo'
    TEN           VARCHAR2(100 BYTE)  NOT NULL,
    -- SHA-256 của key, 64 ký tự hex thường; DB không lưu key gốc
    KEY_HASH      CHAR(64 BYTE)       NOT NULL,
    -- các scope cách nhau dấu phẩy, vd 'tra_cuu,tim_kiem'
    SCOPES        VARCHAR2(200 BYTE)  NOT NULL,
    -- 1 = đang dùng, 0 = đã thu hồi
    TRANG_THAI    NUMBER(1)           DEFAULT 1 NOT NULL,
    NGAY_TAO      DATE                DEFAULT SYSDATE NOT NULL,
    CONSTRAINT PK_API_KEY PRIMARY KEY (ID),
    CONSTRAINT UK_API_KEY_TEN UNIQUE (TEN),
    CONSTRAINT UK_API_KEY_HASH UNIQUE (KEY_HASH),
    CONSTRAINT CK_API_KEY_TT CHECK (TRANG_THAI IN (0, 1))
);


-- Mỗi lần gọi API 1 dòng; API 2 (tra cứu lô) mỗi mã 1 dòng, để tra được "ai đã tra cứu ai".
-- API ghi bất đồng bộ theo lô (api/audit.py), không ghi trong lúc trả lời.
CREATE TABLE DHUB.API_AUDIT_LOG (
    ID            NUMBER GENERATED ALWAYS AS IDENTITY,
    -- lúc nhận yêu cầu (giờ Việt Nam), không phải lúc ghi xuống DB
    THOI_GIAN     TIMESTAMP           NOT NULL,
    -- tên key; NULL khi thiếu key hoặc key sai
    KEY_TEN       VARCHAR2(100 BYTE),
    -- tra_cuu / tra_cuu_lo / tim_kiem / thay_doi
    API           VARCHAR2(20 BYTE)   NOT NULL,
    -- mã tra cứu, tham số tìm kiếm hoặc con trỏ
    THAM_SO       VARCHAR2(1000 CHAR),
    -- mã HTTP trả về; với tra_cuu_lo là kết quả của từng mã (200 / 404 / 409)
    MA_HTTP       NUMBER(3)           NOT NULL,
    SO_KET_QUA    NUMBER,
    THOI_GIAN_MS  NUMBER,
    CONSTRAINT PK_API_AUDIT_LOG PRIMARY KEY (ID)
);


GRANT SELECT ON DHUB.C360_THONG_TIN_CA_NHAN TO &1;
GRANT SELECT ON DHUB.C360_DA_XOA TO &1;
GRANT SELECT ON DHUB.API_KEY TO &1;
-- cờ TAM_DUNG: C360 đang nạp lại thì API trả 503
GRANT SELECT ON DHUB.C360_SYNC_CONTROL TO &1;
GRANT INSERT ON DHUB.API_AUDIT_LOG TO &1;

EXIT;
