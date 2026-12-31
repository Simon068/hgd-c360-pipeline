# Báo cáo kiểm thử toàn trình: Batch 05 (7,9 triệu công dân, code sau khi sửa 26 bug)

Dựng lại Mirror và C360 từ dữ liệu nguồn của [Batch 04](Bao_cao_kiem_thu_batch_04.md) bằng code mới, chạy qua Airflow, rồi so với code cũ trên cùng máy.

- **Dữ liệu:** 8.542.007 dòng nguồn có sẵn (không sinh lại bằng Script 1). Script 2 thêm 50.000 người mới và 9 kịch bản × 100 người.
- **Thời gian:** 31/12/2026, 12:22–14:20.
- **Môi trường:** máy ảo Oracle Cloud (4 OCPU, 32 GB RAM), Oracle Free, bảng Mirror bản 23 cột.
- **Kết luận:** cả hai lần đối soát đều đạt, 50.900 dòng kết quả mong đợi sai 0. Full Load, đối soát và cập nhật biến động đều nhanh hơn; nạp C360 không đổi. Lần bấm đầu tiên bị hỏng do xóa archive log chưa đúng cách (mục 3).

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
