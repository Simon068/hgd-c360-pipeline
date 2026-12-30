# Danh sách bug pipeline C360 (30/12/2026)

**Bản 7,9 triệu người:** hai lần đối soát đều đạt, 8.542.007 dòng nguồn khớp Mirror, 7.760.768 công dân khớp C360. Các bug dưới đây nằm ở những tình huống Script 2 không sinh ra, nên các lượt chạy đó không lộ.

**Cách thử:** chạy lại từng tình huống trên bộ riêng khoảng 100 nghìn người (17:00 ngày 30/12), không đụng bản 7,9 triệu. Chỉ bug 13 đã sửa, các bug khác chưa sửa.

| # | Mức | Bug | Khi nào xảy ra | Hậu quả | Chỗ gây ra | Hướng sửa | Trạng thái |
|---|---|---|---|---|---|---|---|
| 1 | Mất dữ liệu | Đổi chéo hoặc gộp mã công dân trong cùng một hộ | Hai người bị nhập ngược mã, nguồn sửa bằng một câu `UPDATE` đổi chéo. Dễ gặp hơn: gộp hồ sơ trùng, sửa dòng B sang mã A rồi xóa dòng A cũ | Nguồn còn 2 dòng, Mirror còn 1, C360 mất 1 người | [vss-source.json:17](../docker/connect/vss-source.json#L17), [mirror-sink.json:16](../docker/connect/mirror-sink.json#L16) | Nạp bù các khóa mà đối soát báo lệch; ghi rõ giới hạn của khóa `(MA_CD, MA_HO_GD)` | **Tái hiện được**: Nguồn 2, Mirror 1, C360 1. Gộp mã: Nguồn 1, Mirror 0. Đối soát báo lệch |
| 2 | Kẹt cả luồng | Dòng có mã hộ để trống | Sửa dòng đó một lần ở nguồn | Sink dừng vì trùng khóa, thay đổi của mọi người khác đứng theo; xóa dòng đó thì Mirror vẫn còn | [mirror-sink.json:16](../docker/connect/mirror-sink.json#L16) | Quy ước một giá trị thay cho ô trống ở cả CDC lẫn Full Load, hoặc chặn trước khi nạp | **Tái hiện được**: Sink dừng hẳn sau 34 giây, người khác đổi SĐT không sang Mirror. Đối soát báo lệch |
| 3 | Kẹt, không báo | Nạp lại C360 bị ngắt giữa chừng | Oracle tắt sau khi bảng C360 đã bị làm trống, trong lần chạy tay | C360 trống, Near Real-time thoát ngay mỗi phút, DAG danh mục vẫn xanh. Chỉ đối soát 01:00 báo lệch | [10_near_real_time.sql:48](../sql/c360/10_near_real_time.sql#L48), [c360_danh_muc.py:42](../airflow/dags/c360_danh_muc.py#L42) | DAG kiểm thêm cờ tạm dừng trước khi chạy | **Tái hiện được** ở phía Oracle; chưa chạy qua Airflow |
| 4 | Kẹt | DAG tắt Near Real-time rồi không ai bật lại | Hàng đợi còn dài lúc 00:30, chờ quá 300 giây | Task lỗi, job nằm tắt, các đêm sau DAG cũng dừng, C360 đứng yên tới khi có người sửa | [_c360.py:67](../airflow/dags/_c360.py#L67) | Hết giờ chờ thì bật lại job trước khi báo lỗi | **Tái hiện được** phần chờ: hàng đợi 300.000 dòng thì sau lệnh tắt job còn chạy 98 giây, 57 lô. Chưa đo ca vượt 300 giây |
| 5 | Sai dữ liệu API | Người bị xóa đúng lúc đang nạp lại C360 | Sink xóa người đó khỏi Mirror sau khi đã lấy hàng đợi, trước khi đọc Mirror | API thay đổi không bao giờ báo người đó đã xóa; đối soát vẫn đạt | [09_full_load.sql:106](../sql/c360/09_full_load.sql#L106), [10_near_real_time.sql:127](../sql/c360/10_near_real_time.sql#L127) | Giữ danh sách người trước khi làm trống bảng, nạp xong mới so để ghi người đã rời | **Tái hiện được**. Phải kéo dài thời điểm giao nhau để thử, thực tế hiếm hơn |
| 6 | Chậm | Sửa cột mà C360 không dùng vẫn chạy cả luồng | Nguồn cập nhật hàng loạt một cột ngoài 23 cột | C360 bị ghi lại dù không đổi gì, API thay đổi trả lại tất cả, hàng đợi nghẽn | [vss-source.json:16](../docker/connect/vss-source.json#L16) | Thêm `skip.messages.without.change` vào cấu hình Debezium | **Tái hiện được**: sửa 5.000 dòng thì 4.881 người bị ghi lại, đúng ra là 0 |
| 7 | Trung bình | Airflow không thấy Sink hỏng | Task của Sink lỗi nhưng connector vẫn báo đang chạy | DAG danh mục chạy tiếp như bình thường | [cdc_connectors.py:57](../jobs/cdc_connectors.py#L57) | Đọc thêm trạng thái task, không chỉ connector | **Xác nhận bằng giả lập**: task hỏng, hàm kiểm tra vẫn trả `RUNNING` |
| 8 | Trung bình | DAG khởi tạo không nhận cấu hình connector mới | Đổi file cấu hình rồi chạy lại DAG trên máy đã có connector | Cấu hình cũ vẫn chạy, ví dụ vẫn gửi đủ 111 cột sang bảng 23 cột | [cdc_connectors.py:66](../jobs/cdc_connectors.py#L66) | Đẩy lại cấu hình từ file sau khi dừng connector | **Xác nhận bằng giả lập**: chỉ gửi lệnh dừng, không gửi cấu hình. Chưa thử hậu quả thật |
| 9 | Nhỏ | Một mã quá dài làm hỏng cả lô tra cứu | API tra cứu theo lô nhận một mã từ 32.768 ký tự trở lên | Cả lô báo lỗi 500, các mã đúng cũng không có kết quả | [main.py:131](../api/main.py#L131) | Trả lỗi riêng cho mã đó | **Tái hiện được** ở hàm tra cứu, chưa gọi qua HTTP |
| 10 | Nguy cơ chậm | Vài câu trong Near Real-time chưa ép đi index | Thống kê bảng C360 thay đổi, Oracle chọn cách quét cả bảng | Mỗi lô chậm dần theo số người, giống bug 13 | [10_near_real_time.sql:69](../sql/c360/10_near_real_time.sql#L69), [133](../sql/c360/10_near_real_time.sql#L133), [139](../sql/c360/10_near_real_time.sql#L139) | Thêm hint như các câu đã sửa | **Không tái hiện được** trên bộ nhỏ, mọi câu đều đi index. Chưa xem trên bộ lớn |
| 11 | Nhỏ | Mã quốc tịch viết chữ thường bị coi là sai | Nguồn ghi `vn` thay vì `VN` | Quốc tịch bỏ trống, gắn cờ lỗi sai | [05_v_chuan_hoa.sql:25](../sql/c360/05_v_chuan_hoa.sql#L25) | Đổi sang chữ hoa trước khi tra, như bài helper | **Tái hiện được** |
| 12 | Nhỏ | Tài liệu thiết kế không khớp code | | Mục 1.5 và câu hỏi 10 ghi dashboard không dùng bảng tổng hợp, code thì có | [Basic_and_Detail_Design.md:163](Basic_and_Detail_Design.md#L163), [382](Basic_and_Detail_Design.md#L382) | Sửa hai dòng tài liệu | Đọc tài liệu xác nhận |
| 13 | Chậm | Near Real-time quét cả bảng C360 mỗi lô | C360 có vài triệu người trở lên | Một lô 5.000 mã mất 63–75 giây | [10_near_real_time.sql:127](../sql/c360/10_near_real_time.sql#L127) | Đi từ mã trong lô, tra từng người qua index | **Đã sửa**: còn 4,7–10,6 giây, đối soát đạt |
| 14 | Nhỏ | Chữ trên dashboard không khớp quy tắc gắn cờ mới | Từ ngày 30/12 ô nguồn để trống không gắn cờ nữa | Tab 2 ghi "Chưa xác định" luôn 100% có lỗi, biểu đồ ra 98,2% (538 trên 29.970 người không có cờ). Nhãn "Số điện thoại sai hoặc trống", "Ngày sinh sai hoặc trống" cũng không còn đúng | [HGD_C360_2.yaml:219](../docker/superset/dashboard/dashboards/HGD_C360_2.yaml#L219), [C360_tong_quan.yaml:490](../docker/superset/dashboard/dashboards/C360_tong_quan.yaml#L490), [tq_232.yaml:2](../docker/superset/dashboard/charts/tq_232.yaml#L2), [Ty_le_loi_theo_tinh_9.yaml:2](../docker/superset/dashboard/charts/Ty_le_loi_theo_tinh_9.yaml#L2), [v_bi_dq_co_3.yaml:105](../docker/superset/dashboard/datasets/HGD_C360/v_bi_dq_co_3.yaml#L105), [v_bi_dq_tinh_co_8.yaml:130](../docker/superset/dashboard/datasets/HGD_C360/v_bi_dq_tinh_co_8.yaml#L130), [Basic_and_Detail_Design.md:296](Basic_and_Detail_Design.md#L296) | Sửa câu chữ và nhãn, số liệu giữ nguyên | **Thấy trên dashboard** bản 7,9 triệu |

## Thứ tự nên sửa (đề xuất, chưa chốt)

1. **Bug 1, 2, 7, 6:** mất dữ liệu hoặc dừng cả luồng; bug 7 làm bug 2 khó phát hiện; bug 6 gây nghẽn khi nguồn cập nhật hàng loạt.
2. **Bug 3, 4, 8, 11, 12, 14:** sửa ngắn, gom chung một lượt.
3. **Bug 5:** hiếm gặp nhưng phải đổi cách nạp C360, làm sau.
4. **Bug 9, 10:** khó gặp hoặc chưa tái hiện được, để cuối.

## Đối soát có bắt được không

- Bắt được bug 1 và 2 (báo lệch), nhưng dữ liệu không tự khỏi.
- Không bắt được bug 5, vì đối soát chưa kiểm danh sách người đã rời C360 theo chiều này.

## Chưa kiểm được

- Full Load đọc nguồn quá lâu trong khi nguồn bị sửa nhiều có thể gặp `ORA-01555`.
- Ở 8 triệu dòng, đối soát 01:00 có thể chạy chồng lên DAG danh mục 00:30 nếu đêm đó phải nạp lại C360.
- Bật Oracle và Kafka Connect cùng lúc thì Sink có thể báo lỗi vì Oracle chưa mở xong. Gặp một lần trên bộ thử nhỏ, khởi động lại Sink là hết.
- API tra cứu lô 1.000 mã: đã đo nhanh ở 1 triệu người, chưa xem Oracle chọn cách chạy nào ở 7,9 triệu.
- Họ tên có khoảng trắng đặc biệt (U+00A0) không được gộp như khoảng trắng thường. Đề không nêu ca này nên chưa tính là bug.
