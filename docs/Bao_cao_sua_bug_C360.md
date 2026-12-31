# Báo cáo sửa bug pipeline C360 (31/12/2026)

Mô tả đầy đủ từng bug, cách tái hiện và vị trí code: [Danh_sach_bug_30_12.md](Danh_sach_bug_30_12.md). File này chỉ ghi vì sao sai, có những cách sửa nào và chọn cách nào. **In đậm** là cách đã chọn.

## Tóm tắt

- Cả 26 bug đã sửa code hoặc tài liệu và thử đạt. Cột cuối ghi kết quả code cũ và code mới trên cùng bài thử.
- Bài thử chạy trên cụm nhỏ khoảng 100 nghìn người. Thử hết các ca xong, đối soát cụm này đạt, 0 hồ sơ lỗi. Các ca của Airflow chạy trên Airflow thật nhưng Oracle, Kafka Connect giả. Bản 7,9 triệu người đã chạy lại bằng code mới, hai lần đối soát đều đạt: [Batch 05](Bao_cao_kiem_thu_batch_05.md).
- Phần lớn bug nằm ở tình huống bất thường: hỏng giữa chừng, chạy chồng nhau, dữ liệu trái quy ước. Các lượt chạy bình thường không lộ ra.
- Bug chỉ được tính là xong khi code cũ hỏng, code mới đạt trên cùng một bài thử.

## 1. Mất hoặc sai dữ liệu

| Bug | Vì sao sai | Các cách sửa | Lý do chọn | Kết quả thử |
|---|---|---|---|---|
| 1. Đổi chéo, gộp mã trong cùng hộ | Debezium tách việc đổi khóa thành "xóa khóa cũ, thêm khóa mới". Hai dòng đổi chéo mã cho nhau thì lệnh xóa của dòng này xóa mất dòng kia vừa thêm | a. **Thêm lệnh nạp bù `MIRROR_NAP_BU` cho các mã mà đối soát báo lệch**<br>b. Đổi khóa của Mirror sang cột khác | Đề quy định khóa `(MA_CD, MA_HO_GD)`, nên không đổi khóa. Lệnh so hai lần cách nhau 1 phút để không nạp nhầm chỗ chỉ đang trễ | Đạt. Trước nạp bù: đổi chéo mất 1 trong 2 người, gộp mã mất 1 người. Sau: đủ cả, 0 dòng khác nguồn. Lệch quá giới hạn thì lệnh từ chối chạy |
| 5. Người bị xóa đúng lúc nạp lại C360 | Người đó không có trong bản nạp mới, nên Near Real-time không thấy trên C360 và không ghi là đã rời | a. Giữ bản sao danh sách người trước khi nạp<br>b. **Nạp xong thì dò hàng đợi, ai không còn ở Mirror lẫn C360 thì ghi đã rời** | Cách a tốn thêm vài trăm MB, Oracle Free chỉ còn khoảng 1,4 GB. Hàng đợi đã có sẵn đúng những người bị sót | Đạt. Cũ: không ghi. Mới: người bị xóa có trong danh sách đã rời |
| 19. Người được tính lúc danh mục đang trống | Đêm sau danh mục đầy đủ lại, giống hệt lần nạp C360 trước, nên DAG tưởng không có gì đổi và bỏ qua | a. Lần nào nạp danh mục hỏng cũng nạp lại C360<br>b. **Chỉ nạp lại khi job Near Real-time đã được bật trong lúc danh mục còn dở** | Cách a nạp thừa 21–37 phút dù lần thử lại đã thành công và chưa ai bị tính sai | Đạt trên Airflow thật, Oracle giả. Cũ: đêm sau không nạp lại. Mới: nạp lại đúng 1 lần; tự thử lại được thì không nạp thừa |
| 20. Bỏ qua lỗi Kafka | Code coi mọi lỗi đọc topic là "topic chưa có" | **Chỉ bỏ qua khi topic chưa có, lỗi khác thì dừng** | Dừng rồi thử lại an toàn hơn để Sink đọc lại sự kiện cũ | Đạt với Kafka giả |
| 21. Source báo dừng khi còn đang gửi | Kafka Connect mặc định chỉ đợi task 5 giây rồi báo đã dừng | a. Đợi một khoảng cố định<br>b. **Đợi topic đứng yên 10 giây, quá 300 giây thì báo lỗi** | Thời gian gửi nốt thay đổi theo lượng dữ liệu, đợi cố định có thể thiếu | Đạt với Kafka giả: code cũ sót 4.000 sự kiện, code mới sót 0. Trên Kafka thật thử 2 lượt, Source đều dừng sạch nên cả hai đều sót 0 |

## 2. Kẹt luồng

| Bug | Vì sao sai | Các cách sửa | Lý do chọn | Kết quả thử |
|---|---|---|---|---|
| 2. Dòng có mã hộ để trống | Trong SQL, trống không bằng trống. Sink không tìm ra dòng cũ nên thêm dòng mới, bị trùng khóa và dừng hẳn | a. **Ghi `-` thay cho mã hộ trống khi sang Mirror**<br>b. Loại dòng đó ra | Cách b làm mất người khỏi C360. C360 và API vẫn trả trống như nguồn. Debezium không có sẵn chức năng này nên phải viết một bộ chuyển giá trị nhỏ bằng Java | Đạt. Cũ: Sink dừng sau 34 giây. Mới: thêm, sửa, điền mã hộ, bỏ mã hộ, xóa đều sang đúng, Sink vẫn chạy |
| 3. Nạp C360 bị ngắt giữa chừng | Cờ tạm dừng vẫn bật nên Near Real-time thoát ngay mỗi phút, còn DAG không kiểm cờ này | **DAG kiểm thêm cờ trước khi chạy** | Có sẵn cờ, chỉ thiếu bước đọc | Đạt trên Airflow thật, Oracle giả. Cũ: DAG xanh. Mới: DAG báo lỗi |
| 4. Near Real-time bị tắt rồi không ai bật | Hết giờ đợi thì task báo lỗi và bỏ đó | a. Hỏng ở bước nào cũng bật lại<br>b. **Chỉ bật lại khi hết giờ đợi ở bước tắt** | Bật lại sau khi danh mục hỏng sẽ sinh ra bug 19 | Đạt, cùng bộ thử với bug 3. Cũ: job nằm tắt. Mới: job được bật lại |
| 7, 18. Không thấy Source, Sink hỏng | DAG chỉ đọc trạng thái connector của Sink. Task bên trong hỏng thì connector vẫn báo đang chạy, còn Source thì không kiểm | **Kiểm cả Source, Sink và task của chúng**; DAG khởi tạo kiểm thêm lần nữa ở cuối | Hai bug cùng một gốc nên sửa chung một hàm | Đạt, cùng bộ thử với bug 3. Cũ: DAG xanh khi Source hỏng. Mới: cả hai DAG báo lỗi |
| 15. DAG khởi tạo báo lỗi thay vì đợi | Hai DAG cùng tắt bật một job; DAG khởi tạo chỉ thử lại sau 2 phút, trong khi DAG danh mục có thể chạy 38 phút | a. Tăng số lần thử lại<br>b. **Khởi tạo đợi danh mục; danh mục gặp khởi tạo thì bỏ qua lượt đó** | Cách a vẫn phải đoán thời gian. Chỉ đợi một chiều thì hai DAG không đợi lẫn nhau | Đạt trên Airflow riêng; lượt 7,9 triệu sáng 31/12 chạy đủ 9/9 task |
| 17. Airflow thiếu RAM | Airflow lúc rảnh 1,2 GB, Spark 2,2 GB, vượt giới hạn 3 GB | a. Giảm bộ nhớ của Spark<br>b. **Nâng giới hạn lên 8 GB** | Mức 5 GB đã đủ, 8 GB để dư chỗ | Đạt. `c360_khoi_tao` 7,9 triệu người xong trong 34 phút ở mức 5 GB, dùng cao nhất 2,8 GB, không bị dừng lần nào |
| 22. Task chạy mãi không báo | Không task nào có giới hạn thời gian | a. Chỉ đặt `execution_timeout` của Airflow<br>b. **Đặt thêm giới hạn ở kết nối Oracle (`call_timeout`)**: 30 phút, bước nạp lớn và đối soát 2 giờ | Airflow không ngắt được lệnh đang chờ Oracle trả lời, chỉ thấy khi thử trên Oracle thật | Đạt trên Oracle thật, giới hạn 5 giây: chỉ đặt giới hạn ở Airflow thì sau 60 giây mới dừng; thêm giới hạn ở kết nối thì dừng sau 5–10 giây, khóa được nhả |

## 3. Chậm

| Bug | Vì sao sai | Các cách sửa | Lý do chọn | Kết quả thử |
|---|---|---|---|---|
| 6. Sửa cột C360 không dùng vẫn chạy cả luồng | Debezium gửi sự kiện cho mọi lần sửa, kể cả khi 23 cột được lấy không đổi | a. **Thêm `skip.messages.without.change` ở Debezium**<br>b. So từng dòng trước khi ghi C360 | Cách a chặn ngay từ đầu luồng, chỉ thêm một dòng cấu hình | Đạt. Sửa 5.000 dòng: cũ 4.881 người bị ghi lại, mới 0 |
| 10. Câu lệnh có thể quét cả C360 | Oracle tự chọn cách chạy theo thống kê; thống kê sai thì chọn quét cả bảng | a. Cập nhật thống kê thường xuyên hơn<br>b. **Ép tìm theo từng mã qua khóa chính; lệnh xóa thì lấy danh sách trước rồi xóa từng mã** | Cách b không phụ thuộc thống kê. Chỉ ép thứ tự nối là chưa đủ, phải chỉ rõ index | Đạt. Cho thống kê sai: cũ 6 câu quét cả bảng, mới 0 |
| 13. Mỗi lô quét cả C360 | Câu lệnh đi từ C360 rồi mới lọc theo lô | **Đi từ các mã trong lô, tra từng người qua index** | Thời gian theo cỡ lô, không theo số người | Đạt: từ 63–75 giây còn 4,7–10,6 giây một lô |
| 23. Lỗi bước lưu thì nạp lại từ đầu | Nạp C360 và lưu dấu vân tay danh mục nằm chung một task | **Tách thành hai task, lưu sau khi bật lại Near Real-time** | Bước lưu hỏng không bắt nạp lại, không để job nằm tắt | Đạt, cùng bộ thử với bug 3. Cũ: nạp 2 lần, job nằm tắt. Mới: nạp 1 lần, job đang bật |
| 25. Lệch thật mà báo đỏ muộn | Thử 3 lần, mỗi lần khoảng 29 phút | a. Không thử lại<br>b. **Thử lại 1 lần** | Cần một lần thử lại cho trường hợp lệch do trễ | Đổi cấu hình |

## 4. Báo sai, API, cấu hình và tài liệu

| Bug | Vì sao sai | Các cách sửa | Lý do chọn | Kết quả thử |
|---|---|---|---|---|
| 8. DAG không nhận cấu hình connector mới | Connector đã có thì DAG chỉ dừng rồi bật lại | a. Xóa rồi tạo lại connector<br>b. **Dừng xong thì nạp lại cấu hình từ file** | Cách a dễ sót vị trí đọc cũ | Đạt trên Kafka Connect thật. Cũ: 5 mục cấu hình vẫn khác file. Mới: khớp file, Sink giữ đúng vị trí đọc |
| 9. Một mã quá dài làm hỏng cả lô | Mã quá dài được gửi thẳng xuống Oracle, cả câu lệnh lỗi | a. Từ chối cả lô<br>b. **Báo 422 riêng cho mã đó** | Các mã đúng vẫn có kết quả; mức 50 ký tự giống API tra cứu một mã | Đạt qua HTTP. Cũ: cả lô lỗi 500. Mới: chỉ mã đó báo 422 |
| 11. Quốc tịch viết thường bị coi là sai | Tra danh mục có phân biệt chữ hoa, chữ thường | **Đổi sang chữ hoa trước khi tra** | Cả 243 mã trong danh mục đều viết hoa | Đạt. Cũ: bỏ trống và gắn cờ sai. Mới: ra VN, không gắn cờ |
| 14. Chữ trên dashboard sai | Quy tắc gắn cờ đổi ngày 30/12, ô để trống không còn bị gắn cờ, nhưng nhãn chưa đổi theo | **Sửa câu chữ và nhãn, giữ số liệu** | Số liệu đang đúng | Đạt. Đã mở dashboard bản 7,9 triệu xem: nhãn mới hiện đúng, không còn câu cũ |
| 16. Đối soát báo lệch giả | Đối soát đếm lúc C360 đang trống để nạp lại | a. Dời giờ chạy<br>b. **Đợi hai DAG kia xong rồi mới chạy** | Thời gian nạp thay đổi theo số người, giờ cố định không chắc | Đạt trên Airflow riêng; lượt 7,9 triệu sáng 31/12 đối soát đạt ngay lần đầu |
| 24. Log Full Load ra cùng lúc | Python giữ log trong bộ nhớ | **Đặt `PYTHONUNBUFFERED=1`** | Bị ngắt giữa chừng vẫn còn log | Đạt. Ngắt giữa chừng: cũ mất hết log, mới còn |
| 12, 26. Tài liệu không khớp code | Code đổi mà tài liệu chưa đổi theo | **Sửa tài liệu** | Code đang đúng | Đã đọc lại |

## 5. Ảnh hưởng thêm của các cách sửa

- **Bug 1:** không ngăn được lúc lệch xảy ra, chỉ sửa lại được. Phải có người chạy lệnh sau khi đối soát báo lệch.
- **Bug 2:** container Connect phải build image riêng. Mirror đang có dữ liệu thì phải chạy lại `c360_khoi_tao` để dòng cũ cũng mang giá trị `-`.
- **Bug 5:** người vừa thêm đã bị loại đúng lúc đang nạp thì API thay đổi có thể báo "đã xóa" một mã mà bên nhận chưa có. Bên nhận không có gì để xóa nên vô hại.
- **Bug 6 (hạn chế):** cách sửa chỉ chặn khi cả 23 cột đều không đổi. `MODIFY_DATE` là một trong 23 cột, nên nguồn chỉ cập nhật `MODIFY_DATE` thì C360 vẫn bị ghi lại. Thử 5.000 dòng: 4.881 người đổi `SYNC_DATE` và API thay đổi trả lại, dù 0 người đổi nội dung. Chưa sửa.
- **Bug 19:** ca nạp hỏng và đã bật tay job thì đêm sau mất thêm một lần nạp C360.
- **Bug 21:** `c360_khoi_tao` chậm thêm ít nhất 10 giây.

## 6. Logic có gì khác trước

Không thêm, bớt hay đổi kiểu cột nào ở mọi bảng. Khóa, cách lọc, cách chọn dòng mới nhất và 9 cờ lỗi giữ nguyên. Các điểm khác:

| Chỗ | Trước | Nay | Bug |
|---|---|---|---|
| Mirror, cột mã hộ | Nguồn để trống thì Mirror cũng trống | Mirror ghi `-`; view 04 đổi lại thành trống nên C360 và API không khác | 2 |
| Debezium Source | Sửa cột nào cũng gửi sự kiện | Chỉ gửi khi một trong 23 cột đổi | 6 |
| View 05, quốc tịch | Tra mã đúng như nguồn ghi | Đổi sang chữ hoa rồi mới tra | 11 |
| `09` nạp lại C360 | Người bị xóa đúng lúc đang nạp không được ghi là đã rời | Nạp xong thì dò hàng đợi để ghi nốt | 5 |
| `10` Near Real-time | Oracle tự chọn cách tìm dòng | Luôn tìm theo từng mã, kết quả không đổi | 10 |
| Đối soát | Phép so nội dung viết trong `RECON_CHAY` | Tách thành view `V_RECON_KHAC_MIRROR`, thêm lệnh `MIRROR_NAP_BU` | 1 |
| DAG `c360_khoi_tao` | 9 task | 11 task: thêm `luu_dau_van_tay`, `luong_binh_thuong` ở cuối | 18, 23 |
| DAG `c360_danh_muc` | 10 task | 11 task: thêm `luu_dau_van_tay` | 23 |
| DAG `c360_doi_soat` | Thử lại 2 lần | Thử lại 1 lần | 25 |

**Vì sao Mirror ghi `-`:** mã hộ nằm trong khóa `(MA_CD, MA_HO_GD)`. Trong SQL, trống không bằng trống, nên Sink không tìm ra dòng cũ để sửa, thêm một dòng nữa thì trùng khóa và dừng cả luồng.
