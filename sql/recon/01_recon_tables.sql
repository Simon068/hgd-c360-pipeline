-- Bang luu ket qua doi soat giua cac tang (De Phan 3 muc 1).
-- Chay 1 lan bang user DHUB:
--   docker exec -i oracle sqlplus dhub/<DST_PASSWORD>@//localhost:1521/FREEPDB1 @/opt/sql/recon/01_recon_tables.sql
--
--   RECON_RUN     : moi lan chay doi soat 1 dong (bat dau, ket thuc, ket qua chung)
--   RECON_KET_QUA : moi chi tieu 1 dong (vd so dong tinh '01TTT' o nguon va Mirror)
-- Luu thanh bang (khong chi in ra man hinh) de xem lai lich su, va de BI / Airflow doc duoc.


CREATE TABLE DHUB.RECON_RUN (
    ID            NUMBER GENERATED ALWAYS AS IDENTITY,
    BAT_DAU       DATE               NOT NULL,
    KET_THUC      DATE,
    -- DAT: moi kiem tra deu dat; LECH: co it nhat 1 kiem tra khong dat; LOI: procedure hong giua chung
    KET_QUA       VARCHAR2(10 BYTE),
    LOI           VARCHAR2(2000 BYTE),
    CONSTRAINT PK_RECON_RUN PRIMARY KEY (ID),
    CONSTRAINT CK_RECON_RUN_KQ CHECK (KET_QUA IN ('DAT', 'LECH', 'LOI'))
);


CREATE TABLE DHUB.RECON_KET_QUA (
    RUN_ID        NUMBER             NOT NULL,
    -- NGUON_MIRROR / MIRROR_C360 / CHAT_LUONG
    NHOM          VARCHAR2(20 BYTE)  NOT NULL,
    -- vd SO_DONG, SO_CONG_DAN, NHIEU_HO_MAU, CON_SOT, CO_LOI
    CHI_TIEU      VARCHAR2(30 BYTE)  NOT NULL,
    -- pham vi cua chi tieu: 'TONG', ma tinh nhu nguon ghi, ten co loi...
    PHAM_VI       VARCHAR2(50 BYTE)  NOT NULL,
    -- 2 gia tri dem so voi nhau: ben tren (nguon / ky vong) va ben duoi (dich / thuc te)
    GIA_TRI_1     NUMBER,
    GIA_TRI_2     NUMBER,
    -- DAT / LECH, hoac THONG_KE voi chi tieu chi de xem (khong co dung sai)
    KET_QUA       VARCHAR2(10 BYTE)  NOT NULL,
    GHI_CHU       VARCHAR2(500 BYTE),
    CONSTRAINT FK_RECON_KET_QUA_RUN FOREIGN KEY (RUN_ID) REFERENCES DHUB.RECON_RUN (ID),
    CONSTRAINT CK_RECON_KET_QUA_KQ CHECK (KET_QUA IN ('DAT', 'LECH', 'THONG_KE'))
);

CREATE INDEX DHUB.IX_RECON_KET_QUA_RUN ON DHUB.RECON_KET_QUA (RUN_ID);

EXIT;
