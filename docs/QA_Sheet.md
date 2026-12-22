# QA — Pipeline HGD → C360

Trạng thái: **Chờ mentor** · **Tạm chốt** (tự quyết, mentor xác nhận sau) · **Đã chốt** (mentor đã trả lời)

| # | Câu hỏi | Trả lời hiện tại | Trạng thái |
|---|---|---|---|
| 1 | "Năm sinh ngoài khoảng hợp lý thì để NULL": khoảng hợp lý là bao nhiêu? | 1900 – 2026 | Đã chốt (18/12) |
| 2 | CDC "đọc thay đổi từ bảng nguồn" có cần cả 3 bảng danh mục không? | Chỉ bảng chính; danh mục đồng bộ bằng Full Load theo lịch | Chờ mentor |
| 3 | Danh mục địa bàn thật (CSV helper gửi) lệch mô tả của Đề mục 2.4: không có cột `STATUS`, mã tỉnh 2 số (`01`), `MA_CHA` của tỉnh là `0003` chứ không NULL. Theo Đề hay theo dữ liệu thật? | Theo dữ liệu thật. Tỉnh nhận diện bằng `IS_CAP_XA = 0`, xã bằng `IS_CAP_XA = 1`; hiệu lực xét `TINH_TRANG` và ngày hiệu lực; cột `STATUS` của bảng nguồn để NULL. Bảng nhân khẩu vẫn ghi mã tỉnh dạng `NNTTT` như Đề | Tạm chốt (22/12) |
| 4 | Danh mục thật không có mã xã cũ nào bị tách sang từ 2 xã mới trở lên, nên không có ca xã mơ hồ mà Đề yêu cầu xử lý. Làm thế nào? | Tạo thêm 2 ca từ chính CSV: chép mã xã cũ `00006` sang một xã khác cùng tỉnh (Hà Nội) và `11956` sang một xã khác tỉnh (Hưng Yên → TP.HCM). Danh mục sau sáp nhập 2025 có thể chưa phản ánh hết thực tế | Tạm chốt (22/12) |
