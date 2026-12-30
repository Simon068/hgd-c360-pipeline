-- Bảng lưu kết quả đối soát giữa các tầng (Đề Phần 3 mục 1).
-- Chạy 1 lần bằng user DHUB:
--   docker exec -i -e NLS_LANG=.AL32UTF8 oracle sqlplus dhub/<DST_PASSWORD>@//localhost:1521/FREEPDB1 @/opt/sql/recon/01_recon_tables.sql
--
--   RECON_RUN     : mỗi lần chạy đối soát 1 dòng (bắt đầu, kết thúc, kết quả chung)
--   RECON_KET_QUA : mỗi chỉ tiêu 1 dòng (vd số dòng tỉnh '01TTT' ở nguồn và Mirror)
-- Lưu thành bảng để xem lại lịch sử, và để BI / Airflow đọc được.


CREATE TABLE DHUB.RECON_RUN (
    ID            NUMBER GENERATED ALWAYS AS IDENTITY,
    BAT_DAU       DATE               NOT NULL,
    KET_THUC      DATE,
    -- DAT: mọi kiểm tra đều đạt; LECH: có ít nhất 1 kiểm tra không đạt; LOI: procedure hỏng giữa chừng
    KET_QUA       VARCHAR2(10 BYTE),
    LOI           VARCHAR2(2000 BYTE),
    CONSTRAINT PK_RECON_RUN PRIMARY KEY (ID),
    CONSTRAINT CK_RECON_RUN_KQ CHECK (KET_QUA IN ('DAT', 'LECH', 'LOI'))
);


CREATE TABLE DHUB.RECON_KET_QUA (
    RUN_ID        NUMBER             NOT NULL,
    -- NGUON_MIRROR / MIRROR_C360 / CHAT_LUONG
    NHOM          VARCHAR2(20 BYTE)  NOT NULL,
    -- vd SO_DONG, NOI_DUNG, SO_CONG_DAN, NHIEU_HO_MAU, CON_SOT, HO_SO_LOI, BANG_TONG_HOP, CO_LOI
    CHI_TIEU      VARCHAR2(30 BYTE)  NOT NULL,
    -- phạm vi của chỉ tiêu: 'TONG', mã tỉnh như nguồn ghi, tên cờ lỗi...
    PHAM_VI       VARCHAR2(50 BYTE)  NOT NULL,
    -- 2 giá trị đếm so với nhau: phía trên (nguồn / kỳ vọng) và phía dưới (đích / thực tế)
    GIA_TRI_1     NUMBER,
    GIA_TRI_2     NUMBER,
    -- DAT / LECH, hoặc THONG_KE với chỉ tiêu chỉ để xem (không có dung sai)
    KET_QUA       VARCHAR2(10 BYTE)  NOT NULL,
    GHI_CHU       VARCHAR2(500 BYTE),
    CONSTRAINT FK_RECON_KET_QUA_RUN FOREIGN KEY (RUN_ID) REFERENCES DHUB.RECON_RUN (ID),
    CONSTRAINT CK_RECON_KET_QUA_KQ CHECK (KET_QUA IN ('DAT', 'LECH', 'THONG_KE'))
);

CREATE INDEX DHUB.IX_RECON_KET_QUA_RUN ON DHUB.RECON_KET_QUA (RUN_ID);

EXIT;
