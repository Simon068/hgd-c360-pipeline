# Báo cáo kiểm thử toàn trình: Batch 05 (7,9 triệu công dân, code sau khi sửa 26 bug)

Dựng lại Mirror và C360 từ dữ liệu nguồn của [Batch 04](Bao_cao_kiem_thu_batch_04.md) bằng code mới, chạy qua Airflow, rồi so với code cũ trên cùng máy.

- **Dữ liệu:** 8.542.007 dòng nguồn có sẵn (không sinh lại bằng Script 1). Script 2 thêm 50.000 người mới và 9 kịch bản × 100 người.
- **Thời gian:** 31/12/2026, 12:22–14:20.
- **Môi trường:** máy ảo Oracle Cloud (4 OCPU, 32 GB RAM), Oracle Free, bảng Mirror bản 23 cột.
- **Kết luận:** cả hai lần đối soát đều đạt, 50.900 dòng kết quả mong đợi sai 0. Full Load, đối soát và cập nhật biến động đều nhanh hơn; nạp C360 không đổi. Các bug tìm được và cách sửa ở mục 6. Lần bấm đầu tiên bị hỏng do xóa archive log chưa đúng cách (mục 3).

## 1. Kết quả, so với code cũ

Cột code cũ lấy từ lượt chạy qua Airflow sáng 31/12 (cùng máy, cùng dữ liệu, cùng tham số). Dòng có dấu * lấy từ Batch 04.

| Bước | Code cũ | Code mới | Kết quả của code mới |
|---|---|---|---|
| 1. Source đọc lại | 63 giây | 73 giây | Có thêm bước đợi topic đứng yên |
| 2. Full Load sang Mirror | 10 phút 7 giây | 7 phút 55 giây | Đủ 8.542.007 dòng |
| 3. Nạp C360 | 22 phút 46 giây | 22 phút 46 giây | 7.760.768 công dân |
| **Cả DAG `c360_khoi_tao`** | **34 phút 14 giây** | **32 phút 6 giây** | 11/11 task đạt ngay lần đầu |
| 4. Đối soát trước biến động | 46 phút | 34 phút 55 giây | `DAT` |
| 5. Script 2 ghi vào nguồn * | 4 phút 26 giây | 3 phút 18 giây | Cả 10 kịch bản đúng ở nguồn |
| 6. C360 nhận đủ biến động * | 33 phút | 23 phút | 50.900 dòng, sai 0; 0 hồ sơ lỗi |
| 7. Đối soát sau biến động * | 29 phút 25 giây | 21 phút 51 giây | `DAT` |

| Đối soát | Trước biến động | Sau biến động |
|---|---|---|
| Nguồn = Mirror | 8.542.007 dòng | 8.591.907 dòng |
| Mirror = C360 | 7.760.768 công dân | 7.809.418 công dân |
| Số dòng lệch nội dung | 0 | 0 |

- **Code mới không làm đổi kết quả:** trước biến động, số công dân và số hồ sơ không mắc lỗi (3.735.062) trùng với Batch 04.
- **Số công dân khớp phép tính:** 7.760.768 + 48.750 (mới, hợp lệ) + 100 (vừa duyệt) + 100 (mã mới) − 300 (rời C360) = 7.809.418.
- **Dashboard:** mở đủ 3 tab, không biểu đồ nào lỗi, tổng số công dân 7.809.418 khớp đối soát. Nhãn mới "Ngày sinh sai", "Số điện thoại sai" và ghi chú về nhóm "Chưa xác định" hiện đúng.

## 2. Vì sao nhanh hơn, chỗ nào không đổi

- **Full Load và đối soát:** Mirror còn 23 cột thay vì 111 nên ít dữ liệu phải đọc và ghi hơn. Bảng Mirror giảm từ 2.947 MB còn 1.731 MB.
- **Nạp C360 không đổi:** bước này vốn chỉ dùng 23 cột đó, bỏ 88 cột còn lại không giúp gì thêm.
- **C360 nhận biến động:** trong 23 phút, gần 22 phút là Debezium đọc hết nhật ký sinh ra lúc nạp C360 rồi mới tới thay đổi của Script 2. Phần Near Real-time chỉ mất 70 giây cho 51.000 mã (11 lô, lô lâu nhất 11,7 giây).

| Tài nguyên | Cao nhất | Giới hạn |
|---|---|---|
| Airflow (gồm Spark) | 2,2 GB | 8 GB |
| Oracle | 2,9 GB | 4 GB |
| Kafka Connect | 1,1 GB | 1,5 GB |
| Dữ liệu trong Oracle | 8,7 GB (Batch 04: 10,3 GB) | 12 GB |
| Archive log sinh ra | 9,9 GB | 80 GB |
| Ổ đĩa còn trống, thấp nhất | 75 GB | |

Không container nào bị dừng vì hết RAM.

## 3. Lần chạy đầu bị hỏng

- **Chuyện xảy ra:** trước khi chạy, 219 file archive log (39,2 GB) được xóa để lấy chỗ. `c360_khoi_tao` bấm lúc 11:55 hỏng ở `source_doc_lai` cả hai lần thử. Mirror lúc đó trống, C360 vẫn còn đủ dữ liệu cũ.
- **Nguyên nhân:** lúc xóa chỉ kiểm mốc Debezium cần để **đọc tiếp**. DAG cho Debezium **đọc lại từ đầu**, khi đó nó tìm từ đoạn redo log cũ nhất còn trên Oracle và cần cả bản lưu của đoạn đó, mà bản lưu đã bị xóa.
- **Cách sửa:** chuyển redo log 6 lần (bằng số nhóm redo) để mọi đoạn còn lại đều có bản lưu mới. Dựng lại lỗi và thử cách sửa trên cụm nhỏ trước, đạt rồi mới làm trên máy chính.
- **Dấu vết:** lịch sử đối soát trên dashboard có một dòng lệch lúc 12:08 ngày 31/12. Lượt đó chạy khi Mirror đang trống, không phải lỗi dữ liệu.

## 4. Lưu ý khi đưa code mới lên máy đang chạy

- Image Connect, cấu hình Source, bảng Mirror và các view phải lên cùng lúc, sau đó chạy `c360_khoi_tao`.
- Superset đã có dashboard thì nạp lại không ghi đè biểu đồ và nhãn cũ. Phải bỏ metadata cũ để nó nạp lại từ đầu; chỉnh sửa trên giao diện (nếu có) sẽ mất, cần export trước.

## 5. Chưa làm trong batch này

- Không sinh lại dữ liệu nguồn bằng Script 1, vì code Script 1 không đổi.
- Không đo lại tốc độ 4 API.
- Các tình huống gây ra 26 bug được thử trên cụm nhỏ, không lặp lại ở 7,9 triệu người: [Bao_cao_sua_bug_C360.md](Bao_cao_sua_bug_C360.md).
- Nguồn chỉ cập nhật `MODIFY_DATE` thì C360 vẫn bị ghi lại dù nội dung không đổi (bug 6, chưa sửa).

## 6. Các bug tìm được và cách sửa

Tổng cộng 36 bug, tìm được từ 30/12 tới hết 31/12. Kết quả thử là so code cũ với code mới trên cùng một bài thử.

| Nhóm | Số bug | Trạng thái |
|---|---|---|
| A–D: dữ liệu, kẹt luồng, chậm, báo sai (số 1–26) | 26 | Đã sửa, code của Batch 05 đã có đủ |
| E: gặp trong lúc chạy Batch 05 (số 27) | 1 | Đã xử lý trên máy chính |
| F: bảo mật và vận hành (số 28–36) | 9 | Đã sửa ở PR #14, thử trên cụm riêng 5.000 người; máy chính chưa dùng |

Số 1–26 giữ đúng số trong [Danh_sach_bug_30_12.md](Danh_sach_bug_30_12.md) (cách tái hiện, vị trí code). Lý do chọn từng cách sửa: [Bao_cao_sua_bug_C360.md](Bao_cao_sua_bug_C360.md).

### A. Mất hoặc sai dữ liệu

| # | Bug | Giải pháp | Kết quả thử |
|---|---|---|---|
| 1 | Đổi chéo hoặc gộp mã công dân trong cùng một hộ: Mirror và C360 mất 1 người | Thêm lệnh `MIRROR_NAP_BU` nạp lại từ nguồn các mã mà đối soát báo lệch. Không ngăn được lúc lệch xảy ra, phải có người chạy lệnh | Sau nạp bù: đủ người, 0 dòng khác nguồn |
| 5 | Người bị xóa đúng lúc C360 đang nạp lại: API thay đổi không báo người đó đã rời | Nạp xong thì dò hàng đợi, ai không còn ở Mirror lẫn C360 thì ghi là đã rời | Cũ: không ghi. Mới: có ghi |
| 19 | Người được tính lúc danh mục đang trống: mất dân tộc, bị gắn cờ sai, đêm sau không được tính lại | Đánh dấu lúc danh mục nạp dở; Near Real-time được bật trong lúc đó thì lượt sau nạp lại C360 | Cũ: bỏ qua. Mới: nạp lại đúng 1 lần |
| 20 | Kafka lỗi mà bước bỏ qua sự kiện cũ vẫn báo thành công: sự kiện cũ có thể đè lên Mirror | Chỉ bỏ qua khi topic chưa có, lỗi khác thì dừng | Đạt với Kafka giả |
| 21 | Source báo đã dừng khi còn đang gửi nốt: sự kiện cũ có thể đè lên Mirror | Đợi topic đứng yên 10 giây rồi mới đặt mốc đọc | Kafka giả: cũ sót 4.000 sự kiện, mới sót 0. Kafka thật: không gặp lại tình huống |

### B. Kẹt luồng

| # | Bug | Giải pháp | Kết quả thử |
|---|---|---|---|
| 2 | Sửa một dòng có mã hộ để trống: Sink dừng, thay đổi của mọi người khác đứng theo | Mirror ghi `-` thay cho mã hộ trống; C360 và API vẫn trả trống như nguồn | Cũ: Sink dừng sau 34 giây. Mới: thêm, sửa, xóa đều đúng |
| 3 | Nạp C360 bị ngắt giữa chừng: C360 trống mà DAG vẫn xanh | DAG kiểm thêm cờ tạm dừng trước khi chạy | Cũ: xanh. Mới: báo lỗi |
| 4 | DAG tắt Near Real-time, chờ quá giờ thì không ai bật lại: C360 đứng yên | Hết giờ chờ thì bật lại rồi mới báo lỗi | Cũ: nằm tắt. Mới: được bật lại |
| 7 | Task bên trong Sink hỏng mà Airflow vẫn thấy đang chạy | Đọc cả trạng thái task, không chỉ connector | Cũ: DAG xanh. Mới: báo lỗi |
| 15 | Bấm DAG khởi tạo lúc DAG danh mục đang chạy: lỗi ngay task đầu | Khởi tạo đợi danh mục xong; danh mục gặp khởi tạo thì bỏ qua lượt đó | Chạy đủ mọi task, cả trên bản 7,9 triệu |
| 17 | Container Airflow 3 GB không đủ cho Full Load 7,9 triệu: Spark bị tắt khi Mirror đã trống | Nâng giới hạn lên 8 GB | Batch 05 dùng cao nhất 2,2 GB, không bị dừng |
| 18 | Debezium Source hỏng mà không DAG nào kiểm | Cả hai DAG kiểm thêm Source và task của nó | Cũ: DAG xanh. Mới: báo lỗi |
| 22 | Oracle treo thì task chạy mãi, không báo đỏ | Đặt giới hạn thời gian ở cả task và kết nối Oracle | Thử giới hạn 5 giây: dừng sau 5–10 giây |

### C. Chậm

| # | Bug | Giải pháp | Kết quả thử |
|---|---|---|---|
| 6 | Nguồn sửa cột mà C360 không dùng, C360 vẫn bị ghi lại | Debezium bỏ qua sự kiện khi 23 cột được lấy không đổi | Sửa 5.000 dòng: cũ 4.881 người bị ghi lại, mới 0 |
| 10 | Vài câu lệnh có thể quét cả bảng C360 khi thống kê của Oracle sai | Ép tìm theo từng mã qua khóa chính | Cũ: 6 câu quét cả bảng. Mới: 0 |
| 13 | Near Real-time quét cả C360 ở mỗi lô | Đi từ các mã trong lô, tra từng người qua index | Một lô từ 63–75 giây còn 4,7–10,6 giây |
| 23 | Nạp C360 xong nhưng bước lưu sau đó lỗi: phải nạp lại từ đầu | Tách bước lưu thành task riêng | Cũ: nạp 2 lần. Mới: 1 lần |
| 25 | Đối soát lệch thật mà khoảng 97 phút mới báo đỏ | Giảm từ 2 lần thử lại còn 1 | Đổi cấu hình, không cần bài thử |

### D. Báo sai, API, cấu hình, tài liệu

| # | Bug | Giải pháp | Kết quả thử |
|---|---|---|---|
| 8 | DAG khởi tạo không nhận cấu hình connector mới | Dừng connector xong thì nạp lại cấu hình từ file | Cũ: 5 mục khác file. Mới: khớp |
| 9 | API tra theo lô: một mã quá dài làm cả lô lỗi 500 | Báo 422 riêng cho mã dài quá 50 ký tự | Các mã khác vẫn có kết quả |
| 11 | Mã quốc tịch viết thường (`vn`) bị coi là sai | Đổi sang chữ hoa trước khi tra danh mục | Ra `VN`, không gắn cờ |
| 14 | Nhãn trên dashboard không khớp quy tắc gắn cờ mới | Sửa câu chữ, giữ nguyên số liệu | Đã mở dashboard bản 7,9 triệu xem |
| 16 | Đối soát chạy lúc C360 đang nạp lại: báo lệch giả | Đối soát đợi hai DAG kia xong mới chạy | Đạt ngay lần đầu ở bản 7,9 triệu |
| 24 | Log Full Load chỉ hiện khi chạy xong, bị ngắt thì mất hết | Cho Python ghi log ra ngay | Ngắt giữa chừng: log vẫn còn |
| 12, 26 | Tài liệu thiết kế không khớp code | Sửa tài liệu | Đã đọc lại |

### E. Gặp trong lúc chạy Batch 05

| # | Bug | Giải pháp | Kết quả thử |
|---|---|---|---|
| 27 | Xóa archive log rồi cho Debezium đọc lại từ đầu: `c360_khoi_tao` hỏng, Mirror trống (mục 3) | Sau khi xóa, chuyển redo log đủ 6 lần rồi mới chạy DAG. Đây là bước làm tay, chưa đưa vào DAG | Chạy lại đạt 11/11 task |

### F. Bảo mật và vận hành (PR #14)

| # | Bug | Giải pháp | Kết quả thử |
|---|---|---|---|
| 28 | Cổng Oracle, Kafka, Connect mở ra mạng, Kafka và Connect không có đăng nhập | Mọi cổng chỉ mở trên `127.0.0.1`, vào từ xa qua SSH tunnel | Cũ: vào được. Mới: bị từ chối |
| 29 | Container chết thì nằm luôn | Tự bật lại (`restart: unless-stopped`) | Oracle, Kafka, API đều tự lên lại |
| 30 | Oracle chết lúc Sink đang ghi, hoặc lên chậm hơn Connect: Sink hỏng mãi | Mỗi phút kiểm hai connector, hỏng thì bật lại | Mirror đủ 5.376 / 5.376 dòng |
| 31 | Kafka chết rồi lên lại, CDC vẫn đứng thêm 5 phút | Bỏ thời gian chờ chia lại việc của Connect | Khoảng 20 giây là chạy tiếp |
| 32 | Tạo lại container Kafka là mất topic và vị trí đọc | Lưu dữ liệu Kafka ở volume riêng | Còn nguyên |
| 33 | Một request 400 MB làm API hết RAM, dù key sai | Quá 512 KB thì trả 413, không đọc hết | Trả lời sau 2–3 ms |
| 34 | Oracle treo thì API chờ mãi | Giới hạn thời gian chờ, quá hạn trả 503 | Cũ: hơn 45 giây chưa trả lời. Mới: 5–20 giây |
| 35 | Audit Log mất cả lô khi ghi lỗi | Đưa lô đó lại hàng đợi, đợt sau ghi tiếp | Cũ: 0 / 200 dòng. Mới: 200 / 200 |
| 36 | API báo 404 cho người có thật lúc C360 đang nạp lại | Xem cờ tạm dừng, trả 503 ở cả 4 API | Cũ: 1.839 lần 404. Mới: 0 |

### Chưa sửa

| Vấn đề | Hậu quả | Hướng xử lý |
|---|---|---|
| Nguồn chỉ cập nhật `MODIFY_DATE` (phần còn lại của bug 6) | C360 vẫn bị ghi lại, API thay đổi trả lại người đó dù nội dung không đổi | So nội dung trước khi ghi C360 |
| Nhiều người dùng chung số định danh nhưng không có cờ lỗi | 13.402 trong 22.259 người dùng chung vẫn được đếm là sạch | Thêm chỉ tiêu thống kê trong đối soát, hoặc thêm cờ |
| Nguồn thay đổi liên tục trong lúc đối soát (suy ra từ code) | Có thể báo lệch giả | Chỉ tính là lệch khi một mã lệch ở cả 2 lần so |
| Nguồn có 2 dòng trùng cả mã công dân và mã hộ (suy ra từ code) | Full Load hỏng khi Mirror đã bị làm trống | Đếm khóa trùng ở nguồn trước khi làm trống Mirror |
| Connector hỏng vì dữ liệu (suy ra từ code, chỉ có từ PR #14) | Bị bật lại mãi mà không ai được báo | Đếm số lần bật lại, quá mức thì dừng và cảnh báo |
