# Kế hoạch 4 tuần

`[x]` xong · `[~]` đang làm · `[ ]` chưa làm

## Tuần 1 – Khảo sát, thiết kế, sinh dữ liệu giả lập, đồng bộ Nguồn → Mirror
- [x] Khảo sát cấu trúc 4 bảng nguồn và quy tắc dữ liệu
- [~] Viết Basic Design và Detail Design cho toàn bộ luồng, liệt kê vấn đề chưa rõ vào QA
  - Xong (25/12): viết lại `Basic_and_Detail_Design.md` theo code hiện tại (Bước 1–8, quyết định thiết kế, kết quả kiểm chứng)
  - Còn: thay sơ đồ tổng thể (bản 23/12 còn vẽ Airflow nét đứt), đang vẽ lại bản đơn giản
- [x] Viết script sinh dữ liệu giả lập ban đầu, cài dữ liệu bẩn theo Phần 1
- [x] Viết script đẩy biến động dữ liệu nguồn
- [x] Thiết kế bảng Mirror, code job Full Load
- [x] Cấu hình Kafka + Debezium (Source / Sink) để đồng bộ CDC

## Tuần 2 – Chuẩn hóa dữ liệu & đồng bộ Near Real-time (Mirror → C360)
- [x] Thiết kế View danh mục, 2 bảng Map (`C360_MAP_DBHC_TINH` / `_XA`), bảng `C360_THONG_TIN_CA_NHAN`, các bảng Queue, Sync Control, Sync Log
  - Xong (18/12): view danh mục, 2 bảng Map + procedure làm mới, bảng C360
  - Xong (21/12): Queue, Sync Control, Sync Log
- [x] Viết logic chuẩn hóa dùng chung: khử trùng, lọc nghiệp vụ, map Tỉnh / Xã, làm sạch ngày sinh / SĐT / CCCD, gán `DQ_FLAGS`
  - Xong (18/12): lọc nghiệp vụ + khử trùng (view `V_C360_NHANKHAU_HOP_LE`, đối soát số công dân theo yêu cầu nghiệm thu khớp)
  - Xong (21/12): chuẩn hóa + `DQ_FLAGS` (view `V_C360_CHUAN_HOA`), tính lại bằng Python lệch 0 ô
- [x] Job Full Load và Trigger + Procedure cập nhật Near Real-time mỗi phút
  - Xong (21/12): `C360_FULL_LOAD`, trigger, `C360_NEAR_REAL_TIME` + job mỗi phút; thử bằng dòng giả trên Mirror
- [x] Chạy script biến động để test CDC → Near Real-time C360: thêm mới, sửa, đổi `MA_CD`, xóa, chuyển trạng thái không hợp lệ
  - Xong (21/12): 9 kịch bản × 100 người đúng 900/900; thêm 50.000 người mới đúng 50.000/50.000

## Tuần 3 – Đối soát, Dashboard BI, REST API
- [x] Job đối soát tự động giữa 3 tầng (Nguồn ↔ Mirror ↔ C360) và thống kê kết quả chuẩn hóa
  - Xong (22/12): procedure `DHUB.RECON_CHAY` ghi kết quả vào `RECON_RUN` / `RECON_KET_QUA`; dữ liệu sạch đạt hết; hai lần cố tình làm hỏng (ghi sai C360, tắt Connect) đều bị phát hiện đúng chỉ tiêu
  - Lịch chạy tự động: gắn vào Airflow DAG ở tuần 4
- [x] Bảng tổng hợp / view báo cáo và 3 nhóm Dashboard BI
  - Xong (23/12): 5 view `V_BI_*` (user chỉ đọc `BI_RO`), dashboard Superset 13 biểu đồ / 3 nhóm, làm mới 60 giây; export trong `docker/superset/dashboard/`, volume chưa nạp lần nào thì tự nạp khi khởi động; sau Script 2 tổng nhóm 1 khớp C360 (97.671)
- [x] Index trên C360, REST API tra cứu (4 API + X-API-Key + Audit Log)
  - Xong (23/12): 4 index trên C360, 4 API + X-API-Key (lưu SHA-256, phân quyền theo scope) + Audit Log ghi bất đồng bộ; kế hoạch thực thi của cả 4 API đều đi index; đối chiếu manifest Script 2 qua API đạt 65/65
  - Đo lại (25/12) trên C360 97.469 dòng: API 1, 3, 4 và API 2 đến 500 mã đi index; API 2 với 1.000 mã Oracle chọn quét full C360, chưa xử lý

## Tuần 4 – Airflow, kiểm thử toàn trình, nghiệm thu
- [x] Đưa các job lên Airflow DAG (lịch chạy, tham số, retry)
  - Xong (24/12): 3 DAG `c360_khoi_tao` (chạy tay, dựng lại luồng), `c360_danh_muc` (00:30), `c360_doi_soat` (01:00); có tham số và retry; chạy thử cả 3 đạt
- [x] Kiểm thử toàn trình: seed → Full Load → CDC & Near Real-time → biến động → kiểm tra Mirror, C360, BI, API
  - Xong (25/12): Script 1 (50.000 người) → `c360_khoi_tao` 9/9 task → Script 2 (50.000 người mới + 9 kịch bản × 100 người) → Mirror khớp nguồn sau 46 giây, C360 đủ sau khoảng 1 phút, khớp manifest 50.900/50.900; BI bằng C360, 13/13 biểu đồ chạy; API 17/17 ca; không container nào bị kill
- [x] Đối soát trước và sau khi đẩy biến động
  - Xong (25/12): lần 302 (trước) và 303 (sau) đều `DAT`; số công dân 48.819 = 48.819 rồi 97.469 = 97.469; `CON_SOT` 0
- [~] Hoàn thiện tài liệu, báo cáo kết quả test, nghiệm thu
  - Xong (25/12): Basic & Detail Design, báo cáo kiểm thử `docs/Bao_cao_kiem_thu.md`
  - Còn: thay sơ đồ tổng thể, nghiệm thu
