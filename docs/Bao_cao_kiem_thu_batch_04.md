# Báo cáo kiểm thử toàn trình: Batch 04 (7,9 triệu công dân)

Chạy lại kịch bản của [Batch 03](Bao_cao_kiem_thu_batch_03.md) với dữ liệu gấp 2,6 lần.

- **Dữ liệu:** Script 1 sinh 7.900.000 công dân (8.492.107 dòng). Script 2 thêm 50.000 người mới và 9 kịch bản × 100 người.
- **Thời gian:** 30/12/2026, 14:07–17:25. Phần chạy qua Airflow còn tiếp tục sau đó (mục 6).
- **Môi trường:** máy ảo Oracle Cloud (4 OCPU, 32 GB RAM), Oracle Free, bảng Mirror bản 111 cột.
- **Kết luận:** dữ liệu đi đúng từ nguồn tới C360 ở 7,9 triệu công dân: cả hai lần đối soát đều đạt, 50.900 dòng kết quả mong đợi sai 0; cố ý làm sai 1 dòng thì đối soát chỉ ra đúng dòng đó. Lần chạy lộ ra một chỗ chậm ở Near Real-time, đã sửa. Kịch bản của Script 2 không chạm tới một số tình huống khác; thử riêng các tình huống đó tìm ra thêm lỗi, chưa sửa (mục 5).

## 1. Kết quả

| Bước | Cách chạy | Thời gian | Kết quả |
|---|---|---|---|
| 1. Sinh dữ liệu ban đầu | Script 1 `generator.seed --persons 7900000 --seed 42` | 19 phút 7 giây | 8.492.107 dòng |
| 2. Full Load sang Mirror | `jobs.full_load` | 8 phút 4 giây | Đủ 8.492.107 dòng |
| 3. Nạp C360 | `C360_FULL_LOAD` | 21 phút 16 giây | 7.712.118 công dân |
| 4. Đối soát trước biến động | `RECON_CHAY` | 42 phút 29 giây | `DAT`; số công dân 7.712.118 = 7.712.118 |
| 5. Đẩy biến động | Script 2 `generator.delta` | 4 phút 26 giây | Cả 10 kịch bản đúng ở nguồn 100% |
| 6. Cập nhật Mirror, C360 | CDC + job Near Real-time | 33 phút (mục 3) | 51.300 bản tin Kafka, 0 lô lỗi, 0 hồ sơ lỗi |
| 7. Đối soát sau biến động | `RECON_CHAY` | 29 phút 25 giây | `DAT`; Nguồn = Mirror 8.542.007 dòng; số công dân 7.760.768 = 7.760.768 |
| 8. So với kết quả mong đợi | Manifest của Script 2 với C360 | | 50.900 dòng, sai 0 |
| 9. Đối soát khi có 1 dòng sai | Cố ý sửa sai số điện thoại của 1 người trong Mirror rồi chạy `RECON_CHAY` | 32 phút 14 giây | `LECH`; báo đúng 1 dòng, đúng mã đã sửa, trong 8.542.007 dòng |
| 10. BI | Dashboard 3 tab | 16 giây cho 34 biểu đồ (cả 2 dashboard trong repo) | Mọi biểu đồ có kết quả, chậm nhất 3,1 giây. Đo trước Script 2 nên biểu đồ Near Real-time lúc đó chưa có dữ liệu |
| 11. API | 4 API | Bảng dưới | Cả 4 API trả kết quả |

- Đối soát so cả nội dung từng dòng giữa Nguồn, Mirror và C360, không chỉ đếm số dòng: ở hai lần đối soát đạt, số dòng lệch nội dung là 0.
- Ở bước 9, số dòng và số công dân hai bên vẫn bằng nhau, chỉ phép so nội dung phát hiện được dòng sai. Dòng đó đã được trả lại giá trị đúng sau khi thử; chưa đối soát lại sau khi trả.
- Số công dân khớp phép tính: 7.712.118 + 48.750 (mới, hợp lệ) + 100 (vừa duyệt) + 100 (mã mới) − 300 (rời C360) = 7.760.768.
- Dashboard cộng ra đúng số đối soát: 7.605.591 còn sống + 155.177 đã mất = 7.760.768.

Tốc độ API, đo lúc không có việc nào khác chạy:

| API | Trung vị | Chậm nhất |
|---|---|---|
| 1. Tra cứu 1 công dân | 3 ms | 32 ms |
| 2. Tra cứu lô 1.000 mã | 93 ms | 275 ms |
| 3. Tìm kiếm | 5 ms | 26 ms |
| 4. Lấy thay đổi theo trang | 64–67 ms / trang, trang đầu hay trang sâu như nhau | 492 ms |

Thống kê chuẩn hóa sau biến động (trên 7.760.768 dòng C360):

| Cờ | Số dòng | Cờ | Số dòng |
|---|---|---|---|
| `SACH_HOAN_TOAN` | 3.735.062 | `SDT_LOI` | 388.295 |
| `KHONG_SO_DINH_DANH` | 1.558.819 | `QUOC_TICH_KHONG_MAP` | 233.996 |
| `TINH_LECH_XA` | 1.263.195 | `DAN_TOC_KHONG_MAP` | 232.968 |
| `XA_MO_HO` | 676.815 | `NGAY_SINH_LOI` | 232.141 |
| `XA_KHONG_MAP` | 604.358 | `TINH_KHONG_MAP` | 76.345 |

Từ batch này cờ chỉ gắn cho giá trị sai, ô nguồn để trống thì không gắn (trừ `KHONG_SO_DINH_DANH`). Vì vậy tỷ lệ từng cờ không so trực tiếp được với Batch 03.

## 2. So với Batch 03

Hai lần chạy khác máy và code đã đổi ở giữa, nên thời gian chỉ để tham khảo.

| Chỉ số | Batch 03 | Batch 04 |
|---|---|---|
| Dòng nguồn ban đầu | 3.225.199 | 8.492.107 |
| Script 1: thời gian | 582 giây | 1.147 giây |
| Script 1: RAM | 6,4 GB | 0,48 GB |
| Full Load sang Mirror | 128 giây | 484 giây |
| `C360_FULL_LOAD` | 293 giây | 1.276 giây |
| Script 2: thời gian | 761 giây | 266 giây |
| Script 2: RAM | 3,6 GB | 0,28 GB |
| Một lô Near Real-time (tối đa 5.000 khóa) | 0,5–9 giây | 63–75 giây; sau khi sửa 4,7–10,6 giây |
| Đối soát trước / sau | 37 / 42 giây | 2.549 / 1.765 giây |

- **RAM của hai script giảm** vì code mới sinh và ghi theo từng khúc, không giữ toàn bộ dữ liệu trong bộ nhớ.
- **Đối soát lâu hơn nhiều** vì ở Batch 03 thủ tục chưa so nội dung từng dòng. Bước so nội dung được thêm ngày 29/12.

**Tài nguyên cao nhất:**

| Thành phần | RAM | Dữ liệu trong Oracle | Dung lượng |
|---|---|---|---|
| Oracle | 2.794 MB | Bảng nguồn | 2.944 MB |
| Spark (Full Load) | 2.165 MB | Bảng Mirror | 2.947 MB |
| Kafka Connect | 1.255 MB | Bảng C360 | 2.102 MB |
| Kafka | 608 MB | Tổng dữ liệu người dùng | 10.281 MB |

Oracle Free giới hạn 12 GB dữ liệu người dùng, nên 7,9 triệu công dân đã gần mức cao nhất thử được với bản 111 cột. Archive log có lúc lên 13,1 GB.

## 3. Khó khăn gặp phải

**Biến động lên C360 chậm:** Script 2 xong lúc 15:47, C360 nhận đủ lúc 16:20, tức 33 phút.

- Khoảng 25 phút đầu là Debezium đọc bù. Lần nạp C360 sinh ra khoảng 6,8 GB redo trong cùng database, Debezium phải đọc qua hết phần đó rồi mới tới thay đổi của Script 2.
- Phần còn lại là Near Real-time ghi vào C360: 5 lô đầu mất 63–75 giây mỗi lô. Nguyên nhân là câu tìm người đã rời C360 quét cả 7,7 triệu dòng ở mỗi lô (đã sửa, mục 4).

**Số đo chưa sạch:** từ 15:43 trên cùng máy có thêm một bộ thử khác chạy song song, và có vài câu kiểm tra quét bảng lớn. Vì vậy thời gian từ Script 2 trở đi (Script 2, 33 phút ở trên, đối soát lần 2) có thể dài hơn thực tế.

## 4. Đã sửa

| Vấn đề | Cách sửa | Kết quả thử |
|---|---|---|
| Near Real-time quét cả bảng C360 ở mỗi lô | `sql/c360/10_near_real_time.sql`: đi từ mã trong lô, tra từng người qua index | Lô 5.000 khóa: 63–75 giây còn 4,7–10,6 giây; đối soát sau đó `DAT` |

Bản sửa được áp dụng giữa lúc chạy, sau 5 lô đầu. Chưa chạy lại cả luồng từ đầu với code này.

## 5. Tồn tại

Hai lần đối soát đạt chỉ chứng minh luồng đúng với những tình huống Script 2 sinh ra. Chiều 30/12, các tình huống khác được thử trên bộ riêng khoảng 100 nghìn người. Danh sách đầy đủ ở [Danh_sach_bug_30_12.md](Danh_sach_bug_30_12.md). Các lỗi nặng nhất:

- **Mất dữ liệu:** đổi chéo hoặc gộp mã công dân trong cùng một hộ thì Mirror thiếu dòng, C360 thiếu người. Đối soát báo lệch nhưng dữ liệu không tự khỏi.
- **Dừng cả luồng CDC:** sửa một dòng có mã hộ để trống thì Sink dừng, thay đổi của mọi người khác đứng theo.
- **Kẹt không báo:** nạp C360 bị ngắt giữa chừng thì C360 trống mà DAG danh mục vẫn báo thành công.
- **Chữ trên dashboard chưa theo quy tắc cờ mới:** ghi chú ở tab 2 nói nhóm "Chưa xác định" luôn 100% có lỗi, số thật là 98,2%.

## 6. Chưa xong trong batch này

- **Chạy qua Airflow:** batch này chạy bằng script. Lượt dựng lại bằng DAG `c360_khoi_tao` và hai DAG theo lịch được hẹn từ 20:00 ngày 30/12.
- **Mirror bản 23 cột:** kết quả C360 giống hệt bản 111 cột khi thử với 100 nghìn người. Chưa đo tốc độ, chưa chạy ở 7,9 triệu.
- **`verify_seed.sql`:** chưa chạy ở quy mô này.
