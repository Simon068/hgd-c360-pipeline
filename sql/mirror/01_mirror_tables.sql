-- Bảng Mirror trên DB đích (schema DHUB), Đề Phần 1 mục 2.
-- Chạy 1 lần bằng user DHUB:
--   docker exec -it -e NLS_LANG=.AL32UTF8 oracle sqlplus dhub/<DST_PASSWORD>@//localhost:1521/FREEPDB1 @/opt/sql/mirror/01_mirror_tables.sql
--
-- Thiết kế (chi tiết ở docs/Basic_and_Detail_Design.md, Bước 3):
--   * Bảng nhân khẩu chỉ lấy 23 / 111 cột mà C360 dùng (30/12): kéo đủ 111 cột thì Full Load, CDC và đối soát
--     đều xử lý thêm 88 cột không ai đọc. Tên và kiểu của 23 cột giữ như nguồn.
--     Thêm / bớt cột thì sửa cùng lúc: DDL này, column.include.list (docker/connect/vss-source.json), view 04,
--     chỉ tiêu NOI_DUNG (sql/recon/02). Full Load tự lấy danh sách cột từ bảng Mirror.
--   * Bảng phẳng, không partition theo MA_TINH như nguồn.
--   * Unique Index (MA_CD, MA_HO_GD) không tạo ở đây: job Full Load xóa index trước khi nạp
--     và tạo lại sau khi nạp xong (jobs/full_load.py).
--   * Danh mục dân tộc / quốc tịch giữ PK(ID) như nguồn; DBHC không có PK như nguồn.

CREATE TABLE DHUB.MIR_VSS_HO_GD_NHANKHAU (
    MA_CD                    VARCHAR2(30 BYTE) NOT NULL,
    -- nguồn để trống thì ghi '-': cột này nằm trong khóa của Sink, NULL thì Sink không tìm ra dòng cũ
    MA_HO_GD                 VARCHAR2(30 BYTE),
    HO_TEN                   VARCHAR2(250 BYTE),
    GIOI_TINH                CHAR(1 BYTE),
    NGAY_SINH                NUMBER,
    SO_CMTND                 VARCHAR2(50 BYTE),
    PHONE_NUMBER             VARCHAR2(50 BYTE),
    MA_TINH                  VARCHAR2(10 BYTE),
    MA_XA                    VARCHAR2(10 BYTE),
    QUOC_TICH                VARCHAR2(10 BYTE),
    IS_ALIVE                 CHAR(1 BYTE),
    CREATED_DATE             DATE,
    MODIFY_DATE              DATE,
    TYPEID                   VARCHAR2(2 BYTE),
    MA_TINH_KS               VARCHAR2(5 BYTE),
    MA_XA_KS                 VARCHAR2(5 BYTE),
    ID                       VARCHAR2(40 BYTE),
    MA_CD_OLD                VARCHAR2(30 BYTE),
    TRANG_THAI_DUYET         NUMBER(2),
    DM_DAN_TOC_ID            NUMBER(19),
    MA_TINH_LH               VARCHAR2(10 BYTE),
    MA_XA_LH                 VARCHAR2(10 BYTE),
    SO_CCCD                  VARCHAR2(50 BYTE)
);

CREATE TABLE DHUB.MIR_VSS_DM_DANTOC (
    ID              NUMBER(19)          NOT NULL,
    CAN_CU          VARCHAR2(255 CHAR)  NOT NULL,
    MA              VARCHAR2(2 CHAR)    NOT NULL,
    NGAY_HL         DATE                NOT NULL,
    NGAY_HET_HL     DATE,
    TEN             VARCHAR2(100 CHAR)  NOT NULL,
    CONSTRAINT PK_MIR_VSS_DM_DANTOC PRIMARY KEY (ID)
);

-- Bảng 2.3: danh mục quốc tịch
CREATE TABLE DHUB.MIR_VSS_DM_QUOC_TICH (
    ID              NUMBER(19)          NOT NULL,
    MA              VARCHAR2(2 CHAR)    NOT NULL,
    TEN             VARCHAR2(100 CHAR)  NOT NULL,
    CONSTRAINT PK_MIR_VSS_DM_QUOC_TICH PRIMARY KEY (ID)
);

-- Bảng 2.4: danh mục đơn vị hành chính
CREATE TABLE DHUB.MIR_VSS_DM_DBHC (
    MA_DBHC             VARCHAR2(5 BYTE),
    MA_CHA              VARCHAR2(5 BYTE),
    TEN                 VARCHAR2(200 BYTE),
    TINH_TRANG          VARCHAR2(1 BYTE),
    STATUS              CHAR(1 BYTE),
    CREATED_DATE        DATE,
    ID                  NUMBER(20),
    MA_DBHC_SN          VARCHAR2(200 BYTE),
    IS_LT               NUMBER(1),
    IS_CAP_XA           NUMBER,
    NGAY_HIEU_LUC       TIMESTAMP(6),
    NGAY_HET_HIEU_LUC   TIMESTAMP(6)
);

EXIT;
