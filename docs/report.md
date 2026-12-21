# Các phần có thể gây lỗi khi chạy pipeline

Cập nhật: 21/12/2026. Phạm vi: từ Nguồn đến C360 (đối soát, BI, API chưa làm).

Hiện tại luồng chạy đúng với 150.000 người tự sinh: Nguồn, Mirror và C360 khớp nhau. Các điểm dưới đây chưa gây lỗi trên bộ dữ liệu này, nhưng có thể xảy ra với dữ liệu thật hoặc khi vận hành lâu dài.

## 1. Sai mà không có cảnh báo
Nguy hiểm nhất, vì nhìn kết quả không thấy gì bất thường.

**`DQ_FLAGS` bỏ sót**

| Nguồn ghi | Hệ thống làm | Hậu quả |
|---|---|---|
| SĐT, CCCD toàn số 0; CCCD toàn số 9 | Coi là hợp lệ, không gắn cờ | Tỷ lệ "đã có định danh" cao hơn thực tế |
| Ngày sinh chưa tới, nhưng trong năm 2026 | Coi là hợp lệ, không gắn cờ | Tuổi bị âm |
| Không có họ tên | Không gắn cờ | Bản ghi thiếu tên vẫn được đếm là sạch |

**Chọn sai người hoặc sai dòng**

| Nguồn ghi | Hệ thống làm | Hậu quả |
|---|---|---|
| Ngày sửa ở tương lai (ví dụ 2099) | Chọn dòng đó vì "mới nhất" | Người có nhiều hộ bị kẹt ở dòng đó, sửa ở hộ khác không có tác dụng |
| `TYPEID` viết thường (`gg`) | Không nhận ra là đã báo giảm | Người đã giảm vẫn nằm trên C360 |

## 2. Gắn cờ lỗi dù giá trị vẫn dùng được
Có cảnh báo nên ít nguy hiểm hơn, nhưng làm tỷ lệ lỗi cao hơn thực tế.
- SĐT dạng `+84...`, có dấu chấm hoặc gạch ngang.
- CCCD có khoảng trắng ở giữa.
- Mã xã, mã tỉnh thừa khoảng trắng.

## 3. Lỗi khi vận hành

| Tầng | Chuyện có thể xảy ra | Hậu quả |
|---|---|---|
| CDC | Kafka hoặc Connect dừng | Mirror và C360 đứng yên, vẫn trả dữ liệu cũ, không báo lỗi |
| CDC | Container Kafka bị xóa, hoặc CDC dừng quá lâu | Mất thay đổi, phải Full Load lại |
| CDC | Đẩy cả trăm nghìn thay đổi liên tục | C360 cập nhật trễ; chưa đo trễ bao nhiêu |
| Danh mục | Tỉnh, xã thay đổi mà không nạp lại | C360 tiếp tục dùng mã cũ, không báo lỗi |
| C360 | Nạp lại Mirror mà quên chạy Full Load C360 | C360 giữ kết quả cũ |
| C360 | Một dòng gây lỗi khi ghi | Cả lô tối đa 5.000 dòng bị chặn, thử lại mỗi phút |
| C360 | Full Load hỏng giữa chừng | Bảng C360 trống, luồng mỗi phút tạm dừng đến khi chạy lại |
| Hạ tầng | Hết RAM | Container dừng đột ngột. Connect từng dừng với mã 137, chưa rõ nguyên nhân |

Chưa có cảnh báo tự động và container dừng không tự bật lại, nên hiện phải kiểm tra bằng tay.

## 4. Giới hạn của việc kiểm thử
- Dữ liệu, quy tắc và bài kiểm tra đều dựa trên cùng một cách hiểu đề. Khớp nhau chứng minh code làm đúng cách hiểu đó, chưa chứng minh đúng với dữ liệu thật.
- Lỗi được rải đều khi sinh dữ liệu, nên tỷ lệ lỗi giữa các tỉnh gần bằng nhau. Dữ liệu thật sẽ khác.
- Chưa có người nào có hai dòng trùng ngày sửa, nên quy tắc phân định ca này chưa được thử.
