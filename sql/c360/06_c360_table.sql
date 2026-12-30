-- Bảng đích chuẩn hóa C360: mỗi công dân (MA_CD) đúng 1 dòng (Đề Phần 2).
-- Chạy 1 lần bằng user DHUB:
--   docker exec -i -e NLS_LANG=.AL32UTF8 oracle sqlplus dhub/<DST_PASSWORD>@//localhost:1521/FREEPDB1 @/opt/sql/c360/06_c360_table.sql
--
-- Dữ liệu do view 05 sinh ra; Full Load và Near Real-time cùng ghi vào bảng này.
-- Cột chọn theo yêu cầu của Đề:
--   Phần 2: họ tên + không dấu, ngày sinh (+ gốc), số định danh 12 số, SĐT, dân tộc, quốc tịch,
--           3 nhóm địa chỉ (+ *_GOC), DQ_FLAGS
--   Phần 3: GIOI_TINH, IS_ALIVE (BI), mã cũ để tra cứu (API), SYNC_DATE + ID làm con trỏ phân trang (API)
-- Index phục vụ API ở sql/api/01_c360_indexes.sql; ở đây chỉ có PK.

CREATE TABLE DHUB.C360_THONG_TIN_CA_NHAN (
    -- Khóa và truy vết về dòng nguồn được chọn
    -- MA_CD = mã số BHXH hiện hành; khóa của C360, Queue và Near Real-time
    MA_CD               VARCHAR2(30 BYTE)    NOT NULL,
    -- mã cũ (API 1 dò theo mã cũ khi không thấy mã hiện hành)
    MA_CD_OLD           VARCHAR2(30 BYTE),
    -- hộ của dòng được chọn (dòng mới nhất), dùng cho đối soát Mirror <-> C360
    MA_HO_GD            VARCHAR2(30 BYTE),
    -- ID của dòng nguồn được chọn, cùng SYNC_DATE làm con trỏ API 4
    ID                  VARCHAR2(40 BYTE),
    -- Họ tên: đã cắt khoảng trắng thừa ở đầu / giữa / cuối
    HO_TEN              VARCHAR2(250 BYTE),
    -- không dấu, viết hoa (API 3 tìm theo cột này)
    HO_TEN_KHONG_DAU    VARCHAR2(250 BYTE),
    -- Nhân khẩu (BI)
    GIOI_TINH           CHAR(1 BYTE),
    IS_ALIVE            CHAR(1 BYTE),
    -- Ngày sinh: 'YYYYMMDD' / 'YYYYMM' / 'YYYY'; NULL nếu sai lịch hoặc năm ngoài khoảng hợp lý
    NGAY_SINH           VARCHAR2(8 BYTE),
    NGAY_SINH_GOC       NUMBER,
    -- 12 số đúng cấu trúc CCCD: lấy từ SO_CCCD, không hợp lệ thì xét SO_CMTND
    SO_DINH_DANH        VARCHAR2(12 BYTE),
    -- giữ CMND gốc: BI cần tách "chỉ có CMND 9 số" với "trống"
    SO_CMTND_GOC        VARCHAR2(50 BYTE),
    -- bắt đầu bằng 0, 10 hoặc 11 số
    SO_DIEN_THOAI       VARCHAR2(11 BYTE),
    -- Danh mục
    MA_DAN_TOC          VARCHAR2(2 CHAR),
    TEN_DAN_TOC         VARCHAR2(100 CHAR),
    MA_QUOC_TICH        VARCHAR2(2 CHAR),
    TEN_QUOC_TICH       VARCHAR2(100 CHAR),
    -- 3 nhóm địa chỉ: chuẩn (sau map) + gốc (nguyên giá trị nguồn)
    -- Thường trú
    MA_TINH             VARCHAR2(3 BYTE),
    MA_XA               VARCHAR2(5 BYTE),
    MA_TINH_GOC         VARCHAR2(10 BYTE),
    MA_XA_GOC           VARCHAR2(10 BYTE),
    -- Liên hệ
    MA_TINH_LH          VARCHAR2(3 BYTE),
    MA_XA_LH            VARCHAR2(5 BYTE),
    MA_TINH_LH_GOC      VARCHAR2(10 BYTE),
    MA_XA_LH_GOC        VARCHAR2(10 BYTE),
    -- Nơi khai sinh
    MA_TINH_KS          VARCHAR2(3 BYTE),
    MA_XA_KS            VARCHAR2(5 BYTE),
    MA_TINH_KS_GOC      VARCHAR2(5 BYTE),
    MA_XA_KS_GOC        VARCHAR2(5 BYTE),
    -- các mã lỗi nối bằng ';' (vd 'TINH_LECH_XA;SDT_LOI'); NULL = sạch hoàn toàn
    DQ_FLAGS            VARCHAR2(1000 BYTE),
    -- thời điểm dòng được Full Load / Near Real-time ghi (API 4, BI nhóm 3)
    SYNC_DATE           DATE                 NOT NULL,
    CONSTRAINT PK_C360_THONG_TIN_CA_NHAN PRIMARY KEY (MA_CD)
);

COMMENT ON TABLE DHUB.C360_THONG_TIN_CA_NHAN IS 'Thong tin ca nhan chuan hoa, moi MA_CD 1 dong';

EXIT;
