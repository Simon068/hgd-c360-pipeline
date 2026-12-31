# Các phần có thể gây lỗi khi chạy pipeline

Cập nhật: 31/12/2026. Phạm vi: toàn luồng, từ Nguồn đến C360, đối soát, BI, API, Airflow.

Hiện tại luồng chạy đúng với 3 triệu công dân tự sinh (Batch 03): Nguồn, Mirror và C360 khớp nhau, đối soát đạt. Trừ các dòng có ghi Batch 03, các điểm dưới đây chưa gây lỗi trên bộ dữ liệu này, nhưng có thể xảy ra với dữ liệu thật hoặc khi vận hành lâu dài.

## 1. Sai mà không có cảnh báo
Nguy hiểm nhất, vì nhìn kết quả không thấy gì bất thường.

| Nguồn ghi | Hệ thống làm | Hậu quả |
|---|---|---|
| Không có họ tên | Không gắn cờ | Bản ghi thiếu tên vẫn được đếm là sạch |
| Ô để trống (ngày sinh, SĐT, quốc tịch, dân tộc, mã xã, mã tỉnh) | Cột chuẩn để NULL, không gắn cờ | Tỷ lệ lỗi chỉ tính giá trị sai, không cho biết có bao nhiêu ô trống |
| Số bịa nhưng đúng cấu trúc (ví dụ SĐT `0900000000`) | Coi là hợp lệ | Quy tắc chỉ kiểm được dạng số, không biết số có thật hay không |

## 2. Gắn cờ lỗi dù giá trị vẫn dùng được
Có cảnh báo nên ít nguy hiểm hơn, nhưng làm tỷ lệ lỗi cao hơn thực tế.
- SĐT ghi mã nước dạng `0084...`.
- Một ô ghi 2 số điện thoại.

## 3. Lỗi khi vận hành

| Tầng | Chuyện có thể xảy ra | Hậu quả |
|---|---|---|
| CDC | Kafka hoặc Connect dừng | Mirror và C360 đứng yên, vẫn trả dữ liệu cũ, không báo lỗi; đối soát (`DO_TRE_GIAY`) chỉ phát hiện khi chạy, theo lịch là 01:00 hằng ngày |
| CDC | Container Kafka bị xóa, hoặc CDC dừng quá lâu | Mất thay đổi, phải chạy lại DAG `c360_khoi_tao` |
| CDC | Vùng lưu archive log (FRA, 80 GB) đầy | Oracle dừng ghi, nguồn không ghi được. Image không có RMAN nên archive log cộng dồn qua các lần chạy; mỗi lượt dựng lại ở 7,9 triệu công dân sinh khoảng 10 GB |
| CDC | Xóa archive log rồi cho Debezium đọc lại từ đầu (gặp ngày 31/12) | `c360_khoi_tao` hỏng ở `source_doc_lai`, Mirror không được nạp. Xóa xong phải chuyển redo log đủ 6 lần |
| CDC | Redo log quay vòng nhanh hơn Debezium đọc (gặp ở Batch 03) | Source dừng vì `ORA-01368`, không có cảnh báo; nguồn thay đổi trong lúc đó có thể bị mất |
| Near Real-time | Đẩy vài chục nghìn thay đổi liên tục | Job chạy mỗi phút, nên thay đổi đến sau phải chờ lượt kế tiếp. Batch 03 đo lại: 50.000 người mới lên đủ C360 sau khoảng 2 phút, sát mốc 1–2 phút của Đề mục 5 |
| Danh mục | Tỉnh, xã thay đổi trong ngày | C360 dùng mã cũ đến lần nạp danh mục 00:30 hôm sau (DAG `c360_danh_muc`) |
| C360 | Chạy tay `jobs.full_load` mà quên chạy `C360_FULL_LOAD` | C360 giữ kết quả cũ (`TRUNCATE` không kích hoạt trigger). Chạy qua DAG `c360_khoi_tao` thì DAG tự nạp |
| C360 | Một dòng gây lỗi khi ghi | Các dòng sau chờ khoảng 3 phút, rồi dòng lỗi bị tách sang `C360_QUEUE_LOI` (sửa 29/12). Người bị tách giữ giá trị cũ, đối soát báo `LECH`, phải sửa nguyên nhân rồi chạy `C360_XEP_LAI_LOI`. |
| C360 | Full Load hỏng giữa chừng | Bảng C360 trống, luồng mỗi phút tạm dừng đến khi chạy lại |
| API | API 2 tra 1.000 mã một lần | Oracle chọn quét full C360 (đo trên 97.469 dòng), chậm dần khi C360 lớn |

Chưa có cảnh báo gửi đi (email, chat): đối soát lệch hoặc DAG lỗi chỉ hiện trên giao diện Airflow. Container dừng không tự bật lại (compose không đặt `restart`), nên hiện phải kiểm tra bằng tay.

Các điểm bổ sung ngày 31/12, chưa sửa. Dòng có dấu * là suy ra từ code, chưa thử.

| Tầng | Khi nào xảy ra | Hậu quả | Hướng xử lý |
|---|---|---|---|
| API | C360 đang nạp lại (khoảng 23 phút ở 7,9 triệu công dân) | API không xem cờ `TAM_DUNG` nên tra mã nào cũng báo 404, như thể không có người đó; tìm theo tên trả danh sách rỗng | Đang nạp thì trả 503. Cần cấp thêm quyền đọc `C360_SYNC_CONTROL` cho user của API |
| C360 | Nhiều người dùng chung một số định danh | API báo 409, nhưng `DQ_FLAGS` không có cờ cho ca này nên họ vẫn có thể được đếm là sạch hoàn toàn. Số đo sau Batch 05: 22.259 người dùng chung, trong đó 13.402 người đang tính là sạch | Thêm một chỉ tiêu thống kê số dùng chung trong đối soát, hoặc thêm cờ mới. Thêm cờ thì khi một người đổi số phải tính lại cả những người chung số |
| Đối soát * | Nguồn thay đổi liên tục trong lúc đối soát | Mirror trễ theo CDC, C360 trễ thêm khoảng 1 phút, nên có thể báo `LECH` giả cả ở lần thử lại | Chạy lúc nguồn ít thay đổi (lịch hiện là 01:00), hoặc chỉ tính là lệch khi một mã lệch ở cả 2 lần so, như `MIRROR_NAP_BU` đang làm |
| Full Load * | Nguồn có 2 dòng trùng (`MA_CD`, `MA_HO_GD`), kể cả 2 dòng cùng người đều trống mã hộ | Hỏng ở bước tạo Unique Index, lúc Mirror đã bị `TRUNCATE`. C360 giữ dữ liệu cũ, CDC và Near Real-time dừng; chạy lại vẫn hỏng | Đếm cặp khóa trùng ở nguồn trước khi `TRUNCATE`, có thì dừng và in ra các mã trùng |
| API * | Có người gửi request rất lớn vào API 2, không cần key đúng | Body được đọc hết vào RAM trước khi kiểm key và giới hạn 1.000 mã; container chỉ có 256 MB nên có thể bị kill | Chặn theo kích thước trước khi đọc body, trả 413 |
| API * | 4 kết nối Oracle cùng bị treo | Không đặt giới hạn thời gian chờ, nên mọi yêu cầu khác phải đợi, kể cả bước kiểm key và ghi Audit Log | Đặt `call_timeout` cho kết nối và giới hạn thời gian chờ lấy kết nối, quá hạn trả 503 |
| Hạ tầng | Người ngoài tới được cổng 9092, 8083 hoặc 8085 của máy | Kafka, Kafka Connect và Kafka UI không có đăng nhập, cổng mở trên mọi địa chỉ của máy: đọc được dữ liệu, sửa hoặc xóa được connector. Trên máy ảo đang dựa vào tường lửa của cloud | Chỉ mở cổng trên `127.0.0.1`; dùng thật thì bật đăng nhập |
| Hạ tầng | Tải lại image Kafka UI | Dùng tag `latest` nên có thể nhận bản khác với bản đã chạy thử | Ghi cố định phiên bản trong `docker-compose.yml` |

## 4. Giới hạn của việc kiểm thử
- Dữ liệu, quy tắc và bài kiểm tra đều dựa trên cùng một cách hiểu đề. Khớp nhau chứng minh code làm đúng cách hiểu đó, chưa chứng minh đúng với dữ liệu thật.
- Lỗi được rải đều khi sinh dữ liệu, nên tỷ lệ lỗi giữa các tỉnh gần bằng nhau. Dữ liệu thật sẽ khác.
- Chưa có người nào có hai dòng trùng ngày sửa, nên quy tắc phân định ca này chưa được thử.
- Quy mô đã thử lớn nhất là 7,9 triệu công dân (Batch 04 với Mirror 111 cột, Batch 05 với Mirror 23 cột). Quy mô PROD khoảng 138 triệu dòng chưa thử được, vì Oracle Free giới hạn 12 GB dữ liệu.

## 5. Đã xử lý từ bản 21/12
- CCCD và SĐT toàn số 0, CCCD 12 số giống nhau: CCCD phải đúng cấu trúc (3 số đầu khác `000`, số thứ 4 từ 0 đến 3), SĐT phải đúng đầu số; sai thì gắn cờ (30/12).
- CCCD có khoảng trắng, SĐT `+84...` hay có dấu chấm, gạch: bỏ ký tự ngăn cách trước khi kiểm (30/12). Mã xã, mã tỉnh thừa khoảng trắng cũng vậy.
- Ngày sửa ở tương lai không còn được coi là mới nhất; so theo ngày, qua ngày đó thì xét lại (30/12).
- `TYPEID` viết thường hoặc thừa khoảng trắng được nhận ra là mã giảm (30/12).
- Một hồ sơ hỏng làm hỏng cả lần Full Load C360: nay bỏ qua hồ sơ đó, chuyển sang `C360_QUEUE_LOI` (30/12).
- API 4 không báo người đã rời C360: nay trả `THAO_TAC = D` (30/12).
- Spark bị kill vì hết RAM khi container Airflow giới hạn 3 GB (gặp ở Batch 03): nay đặt 8 GB (31/12).
- Đối soát chạy chồng lúc C360 đang nạp lại báo `LECH` giả, DAG khởi tạo báo lỗi khi DAG danh mục đang chạy: nay các DAG đợi nhau (31/12).
- Dashboard quá 60 giây ở 3 triệu dòng (gặp ở Batch 03): view BI nay đọc bảng tổng hợp; ở 7,9 triệu công dân biểu đồ chậm nhất 3,1 giây (30/12).
- Source dừng khi nguồn chưa có thay đổi nào từ lúc tạo connector: bật lại thì mất mọi thay đổi trong lúc dừng, vẫn báo `RUNNING`. Đã thêm `heartbeat.interval.ms` và cho bước khởi tạo chờ snapshot xong hẳn (29/12).
- Đối soát chỉ so số lượng: đã thêm so nội dung từng dòng Nguồn ↔ Mirror và Mirror ↔ C360 (29/12).
- Ngày sinh chưa tới nhưng trong năm hiện tại: view 05 so đủ ngày với `SYSDATE`, chưa tới thì để NULL và gắn `NGAY_SINH_LOI`. Qua ngày đó, `C360_XEP_LAI_THEO_NGAY` (DAG `c360_danh_muc` gọi mỗi ngày) đưa người đó vào Queue để tính lại.
- Danh mục không được nạp lại: DAG `c360_danh_muc` nạp lại 3 danh mục lúc 00:30 hằng ngày, danh mục đổi thì nạp lại C360.
- Đối soát chạy tay: DAG `c360_doi_soat` chạy 01:00 hằng ngày, lệch thì task lỗi và thử lại.
- Độ trễ khi đẩy nhiều thay đổi: đã đo ở Batch 02 và Batch 03. Lô chậm do bảng Mirror chưa có thống kê sau Full Load; `jobs/full_load.py` đã thêm bước lấy thống kê.
