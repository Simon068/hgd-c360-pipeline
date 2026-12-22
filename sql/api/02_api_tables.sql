-- Bang API key va nhat ky tra cuu (De Phan 3 muc 3, Bao mat & Audit Log).
-- Chay 1 lan bang user DHUB, sau 00_api_user.sql (tham so 1 = API_USER trong docker/.env):
--   docker exec -i oracle sqlplus dhub/<DST_PASSWORD>@//localhost:1521/FREEPDB1 @/opt/sql/api/02_api_tables.sql <API_USER>
-- Dang ky key: python -m api.dang_ky_key (key goc nam trong docker/.env, DB chi luu ma bam).
SET VERIFY OFF

-- Moi dong 1 key. Scope = ten API duoc phep goi: tra_cuu (API 1), tra_cuu_lo (API 2),
-- tim_kiem (API 3), thay_doi (API 4).
CREATE TABLE DHUB.API_KEY (
    ID            NUMBER GENERATED ALWAYS AS IDENTITY,
    -- ten he thong dung key, vd 'demo'
    TEN           VARCHAR2(100 BYTE)  NOT NULL,
    -- SHA-256 cua key, 64 ky tu hex thuong. DB khong luu key goc.
    KEY_HASH      CHAR(64 BYTE)       NOT NULL,
    -- cac scope cach nhau dau phay, vd 'tra_cuu,tim_kiem'
    SCOPES        VARCHAR2(200 BYTE)  NOT NULL,
    -- 1 = dang dung, 0 = da thu hoi
    TRANG_THAI    NUMBER(1)           DEFAULT 1 NOT NULL,
    NGAY_TAO      DATE                DEFAULT SYSDATE NOT NULL,
    CONSTRAINT PK_API_KEY PRIMARY KEY (ID),
    CONSTRAINT UK_API_KEY_TEN UNIQUE (TEN),
    CONSTRAINT UK_API_KEY_HASH UNIQUE (KEY_HASH),
    CONSTRAINT CK_API_KEY_TT CHECK (TRANG_THAI IN (0, 1))
);


-- Moi lan goi API 1 dong; API 2 (tra cuu lo) moi ma 1 dong, de tra duoc "ai da tra cuu ai".
-- API ghi bat dong bo theo lo (api/audit.py), khong ghi trong luc tra loi.
CREATE TABLE DHUB.API_AUDIT_LOG (
    ID            NUMBER GENERATED ALWAYS AS IDENTITY,
    -- luc nhan yeu cau (gio Viet Nam), khong phai luc ghi xuong DB
    THOI_GIAN     TIMESTAMP           NOT NULL,
    -- ten key; NULL khi thieu key hoac key sai
    KEY_TEN       VARCHAR2(100 BYTE),
    -- tra_cuu / tra_cuu_lo / tim_kiem / thay_doi
    API           VARCHAR2(20 BYTE)   NOT NULL,
    -- ma tra cuu, tham so tim kiem hoac con tro
    THAM_SO       VARCHAR2(1000 CHAR),
    -- ma HTTP tra ve; voi tra_cuu_lo la ket qua cua tung ma (200 / 404 / 409)
    MA_HTTP       NUMBER(3)           NOT NULL,
    SO_KET_QUA    NUMBER,
    THOI_GIAN_MS  NUMBER,
    CONSTRAINT PK_API_AUDIT_LOG PRIMARY KEY (ID)
);


GRANT SELECT ON DHUB.C360_THONG_TIN_CA_NHAN TO &1;
GRANT SELECT ON DHUB.API_KEY TO &1;
GRANT INSERT ON DHUB.API_AUDIT_LOG TO &1;

EXIT;
