# Báo cáo xử lý 3 nhận xét về C360

Ngày chạy: 29/12/2026, trên GitHub Codespaces, 50.000 công dân sinh bằng Script 1.

## Tóm tắt

| Nhận xét | Thử trên code cũ | Sau khi sửa |
|---|---|---|
| 1. Đồng bộ dừng lâu trong khi nguồn vẫn thay đổi | **Mất dữ liệu thật:** bật lại nhưng Mirror không nhận thay đổi nào trong 40 phút dừng | Mirror khớp nguồn từng dòng sau khoảng 31 giây, C360 xong sau 77 giây |
| 2. Một hồ sơ liên tục gây lỗi | 1 hồ sơ lỗi giữ kẹt cả 6.001 hồ sơ | Tách đúng hồ sơ lỗi, 6.000 hồ sơ còn lại cập nhật trong khoảng 3 giây |
| 3. Đối soát không so nội dung từng bản ghi | Sửa sai 1 số điện thoại trên Mirror, đối soát vẫn báo `DAT` | Đối soát so từng bản ghi, đủ mọi cột, ở cả hai đoạn |

Còn lại: xem mục 5.

## 1. Đồng bộ dừng lâu

### Cách thử
1. Dừng Source (Debezium) 40 phút.
2. Trong lúc đó chạy Script 2 tám đợt, mỗi đợt 1.000 người mới và 50 người cho mỗi kịch bản sửa / xóa. Sau mỗi đợt chuyển redo log, để phần nhật ký cũ chỉ còn trong archive log.
3. Bật lại, so từng dòng Nguồn với Mirror, rồi so C360 với kết quả mong đợi do Script 2 ghi ra.

### Lần đầu, code cũ
Bật lại hơn 8 phút, Mirror vẫn đứng yên. Đối soát đếm được 11.473 dòng khác nguồn, trong khi connector vẫn báo `RUNNING`. Đây là mất hẳn, không phải chậm.

### Nguyên nhân
- Debezium ghi lại vị trí đã đọc để lần sau đọc tiếp. Khi mới tạo connector, vị trí này mang trạng thái "snapshot chưa xong".
- Từ lúc tạo connector đến lúc dừng, nguồn chưa có thay đổi nào, nên trạng thái đó chưa được cập nhật.
- Bật lại, Debezium tưởng lần snapshot trước bị dở nên làm lại từ **thời điểm hiện tại**, bỏ qua đoạn 40 phút ở giữa. Log của nó ghi: `Previous snapshot was cancelled before completion; a new snapshot will be taken`.

Lỗi chỉ xảy ra khi nguồn chưa có thay đổi nào từ lúc tạo connector. Nguồn đã có thay đổi rồi mới dừng thì không gặp.

### Đã sửa
- `docker/connect/vss-source.json`: thêm `heartbeat.interval.ms = 10000`. Cứ 10 giây Debezium phát một nhịp, vị trí đọc được cập nhật dù nguồn không đổi.
- `jobs/cdc_connectors.py`, hàm `wait_snapshot`: chờ vị trí đọc thoát hẳn trạng thái snapshot rồi mới cho Full Load chạy. Lần đo được chờ 60 giây.

### Kết quả sau khi sửa

| Lần thử | Mirror khớp nguồn | Kết quả mong đợi của Script 2 |
|---|---|---|
| Dừng ngắn, cấu hình **cũ** (đối chứng) | Không khớp, mất 1.498 dòng | Không so |
| Dừng ngắn, cấu hình mới | Sau khoảng 7 giây | Đúng 1.453 / 1.453 mã |
| Tắt đột ngột (kill Connect) khi nguồn đang ghi | Sau 70 giây | Đúng 23.137 / 23.137 mã |
| **Dừng đủ 40 phút, cấu hình mới** | Sau khoảng 31 giây | Đúng 11.391 / 11.391 mã |

Ở lần 40 phút, C360 xử lý hết hàng đợi sau 77 giây, đối soát báo `DAT` toàn bộ.

## 2. Hồ sơ lỗi chặn hàng đợi

### Vì sao bị kẹt
Mỗi lượt job lấy tối đa 5.000 dòng đầu hàng đợi, xử lý trong 1 transaction. Một dòng lỗi thì cả lô rollback, phút sau lại lấy đúng 5.000 dòng đó. Vì vậy các hồ sơ phía sau không chỉ chậm mà đứng hẳn.

### Đã sửa (`sql/c360/10_near_real_time.sql`)
1. **Lỗi lần 1, lần 2:** giữ như cũ, phút sau thử lại, vì có thể chỉ là lỗi tạm thời.
2. **Lỗi lần 3 liên tiếp:** chia đôi lô. Nửa chạy được thì ghi luôn, nửa lỗi chia tiếp đến khi còn 1 dòng.
3. **Còn 1 dòng mà vẫn lỗi:** chuyển người đó sang bảng `C360_QUEUE_LOI`, làm tiếp phần còn lại.
4. **Quá 10 hồ sơ lỗi liền nhau, không có hồ sơ nào chạy được xen giữa:** coi là lỗi chung (hết chỗ, view hỏng), không tách ai, giữ nguyên hàng đợi.

Người bị tách giữ giá trị cũ trên C360 và đối soát báo `LECH` cho đến khi xử lý xong. Sửa nguyên nhân rồi chạy `EXEC DHUB.C360_XEP_LAI_LOI` để đưa họ vào lại hàng đợi.

### Kết quả

| Ca thử | Kết quả |
|---|---|
| 1 hồ sơ lỗi đứng trước 6.000 hồ sơ | Tách đúng 1, còn lại cập nhật hết |
| 4 hồ sơ lỗi xen trong 12.000 | Tách đúng 4, 11.996 hồ sơ còn lại cập nhật hết trong 14 giây |
| Lỗi tạm thời 1 lần | Không tách ai, lượt sau làm đủ |
| Lỗi chung, 3.000 hồ sơ chờ | Không tách ai, hết lỗi thì làm đủ |
| Lỗi chung, chỉ có 5 hồ sơ chờ | Cả 5 bị tách (chưa đủ nhiều để nhận ra lỗi chung), đưa vào lại thì làm đủ |
| Sửa nguyên nhân rồi đưa vào lại | Cập nhật được, tự ra khỏi bảng lỗi |
| Hàng đợi commit muộn, cờ tạm dừng, Full Load C360 | Vẫn đúng như trước |

Hồ sơ lỗi ở đây là **giả lập** bằng trigger tạm. Mình chưa tìm được dữ liệu người nào làm hỏng lô thật.

## 3. Đối soát nội dung từng bản ghi

### Vì sao cách cũ chưa đủ
Đối soát cũ so số dòng và độ trễ. Nếu một thay đổi bị mất nhưng thay đổi sau vẫn sang bình thường thì số dòng vẫn bằng nhau, độ trễ vẫn bằng 0, kết quả ra `DAT`.

### Đã sửa (`sql/recon/02_recon_procedure.sql`)
Thêm 3 chỉ tiêu vào `RECON_CHAY`, đều đạt khi bằng 0:

| Nhóm | Chỉ tiêu | Kiểm cái gì |
|---|---|---|
| Nguồn ↔ Mirror | `NOI_DUNG` | Từng dòng, đủ 111 cột |
| Mirror ↔ C360 | `NOI_DUNG` | Từng người, đủ 30 cột: tính lại từ Mirror rồi so với C360 |
| Mirror ↔ C360 | `HO_SO_LOI` | Số người đang nằm trong `C360_QUEUE_LOI` |

DAG `c360_doi_soat` gọi `RECON_CHAY` lúc 01:00 hằng ngày nên tự có các chỉ tiêu này. Cột "Tổng độ lệch" trên dashboard cũng tính thêm số bản ghi khác nội dung (`sql/bi/02_bi_views_bo_sung.sql`).

### Kết quả
- Sửa sai số điện thoại của 1 người trên C360: đối soát mới báo `LECH` và chỉ đúng mã người đó, các chỉ tiêu cũ vẫn `DAT`.
- Khi Source đang dừng: đếm được các dòng khác nội dung giữa Nguồn và Mirror.
- So 1,08 triệu dòng Nguồn với Mirror mất 22 giây. Cả lần đối soát với 50.000–90.000 người mất 4–7 giây.

## 4. File đã sửa

| Phần | File |
|---|---|
| Đồng bộ | `docker/connect/vss-source.json`, `jobs/cdc_connectors.py` |
| Hồ sơ lỗi | `sql/c360/07_queue_control_log.sql`, `09_full_load.sql`, `10_near_real_time.sql` |
| Đối soát | `sql/recon/01_recon_tables.sql`, `02_recon_procedure.sql` |
| BI | `sql/bi/02_bi_views_bo_sung.sql`, `docker/superset/dashboard/charts/tq_249.yaml` |
| Tài liệu | `docs/Basic_and_Detail_Design.md` (Bước 4, 5, 6 và bảng kiểm thử), `docs/report.md` |

## 5. Còn lại
- **Full Load C360 gặp hồ sơ lỗi** thì vẫn hỏng cả lần nạp. Cơ chế tách mới có ở luồng mỗi phút.
- **Chưa có cảnh báo gửi đi** khi đồng bộ dừng. Đối soát chỉ phát hiện khi chạy, theo lịch là 01:00.
- **Chưa thử lại một ca trên đối soát mới:** sửa sai đúng 1 dòng Mirror khi luồng đang chạy bình thường. Ca này mới chạy trên bản cũ (báo `DAT`).
- **Chưa mở Superset** để xem lại dashboard sau khi sửa view.
- **Chưa chạy qua Airflow:** các bước khởi tạo được chạy bằng script, dùng cùng các hàm mà DAG gọi.
- **Chưa thử 3 bản sửa ở 1 triệu và 3 triệu công dân.** Ở 1 triệu dòng mới đo riêng câu so Nguồn với Mirror.

## 6. Tự kiểm lại
Khi dựng lại môi trường, chạy bằng user DHUB:

```sql
-- Chạy đối soát rồi xem các chỉ tiêu lệch, không ra dòng nào là đạt
EXEC DHUB.RECON_CHAY

SELECT NHOM, CHI_TIEU, PHAM_VI, GIA_TRI_1, GIA_TRI_2, GHI_CHU
FROM   DHUB.RECON_KET_QUA
WHERE  RUN_ID = (SELECT MAX(ID) FROM DHUB.RECON_RUN) AND KET_QUA = 'LECH';

-- Hồ sơ đang bị tách và lý do
SELECT MA_CD, SO_LAN, LAN_CUOI, LOI FROM DHUB.C360_QUEUE_LOI;
```

Vị trí đọc của Source (`GET http://localhost:8083/connectors/vss-source/offsets`) là bình thường khi không còn chữ `snapshot_completed`.
