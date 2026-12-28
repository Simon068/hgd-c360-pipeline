# Báo cáo kiểm thử toàn trình: Batch 03 (3 triệu công dân)

Chạy lại kịch bản của [Batch 02](Bao_cao_kiem_thu_batch_02.md) với dữ liệu gấp 3 lần.

- **Dữ liệu:** Script 1 sinh 3.000.000 công dân. Script 2 thêm 50.000 người mới và 9 kịch bản × 100 người.
- **Thời gian:** 28/12/2026. Chạy chính 09:01–11:50, đo lại Near Real-time 16:49–17:16.
- **Môi trường:** GitHub Codespaces (4 nhân, 16 GB RAM), vì laptop không đủ RAM cho Script 1 (6,4 GB) và Script 2 (3,6 GB) khi vẫn chạy các container.
- **Kết luận:** luồng xử lý đúng ở 3 triệu công dân, mọi phép so khớp đều đạt. Lần chạy lộ ra 6 vấn đề về vận hành và tốc độ: 3 đã sửa (mục 4), 3 còn tồn tại (mục 5).

## 1. Kết quả

| Bước | Cách chạy | Kết quả |
|---|---|---|
| 1. Sinh dữ liệu ban đầu | Script 1 `generator.seed --persons 3000000 --seed 42` | 3.225.199 dòng, 3.000.000 công dân; `verify_seed.sql` mục 1–4 khớp Script 1 |
| 2. Full Load + CDC + C360 | DAG `c360_khoi_tao`, 4 luồng | Đạt ở lượt chạy thứ 4 (mục 3); Nguồn = Mirror 3.225.199 dòng; C360 2.928.640 dòng |
| 3. Đối soát trước biến động | DAG `c360_doi_soat` | `DAT`; số công dân 2.928.640 = 2.928.640 |
| 4. Đẩy biến động | Script 2 `generator.delta` | Cả 10 kịch bản đúng ở nguồn 100% |
| 5. Cập nhật Mirror, C360 | CDC + job Near Real-time | 12 lô, 0 lô lỗi; 50.900 dòng kết quả mong đợi, sai 0 |
| 6. Đối soát sau biến động | DAG `c360_doi_soat` | `DAT`; Nguồn = Mirror 3.275.099 dòng; số công dân 2.977.290 = 2.977.290 |
| 7. BI | View `V_BI_*`, dashboard 3 tab | Tổng = số dòng C360; số dòng từng cờ = đối soát. Tab 1 và tab 2 không tải đủ trong 60 giây (mục 3) |
| 8. API | 4 API qua `X-API-Key` | 17/17 ca đạt; API 4 đọc hết 2.977.290 dòng, không trùng |

- `MINUS` hai chiều Nguồn ↔ Mirror và C360 ↔ view 05 đều 0 / 0, cả trước và sau biến động.
- Số công dân khớp phép tính: 2.928.640 + 48.750 (mới) + 100 (vừa duyệt) − 100 (xóa) − 100 (chuyển trạng thái) = 2.977.290.

Thống kê chuẩn hóa sau biến động (trên 2.977.290 dòng C360):

| Cờ | Số dòng | Cờ | Số dòng |
|---|---|---|---|
| `SACH_HOAN_TOAN` | 1.329.944 | `XA_MO_HO` | 259.463 |
| `KHONG_SO_DINH_DANH` | 598.612 | `NGAY_SINH_LOI` | 179.015 |
| `TINH_LECH_XA` | 483.830 | `SDT_LOI` | 149.189 |
| `XA_KHONG_MAP` | 343.193 | `QUOC_TICH_KHONG_MAP` | 89.698 |
| `TINH_KHONG_MAP` | 34.308 | `DAN_TOC_KHONG_MAP` | 89.111 |

## 2. So với Batch 02

Hai lần chạy khác máy và khác số luồng Full Load, nên thời gian chỉ để tham khảo.

| Chỉ số | Batch 02 | Batch 03 |
|---|---|---|
| Dòng nguồn ban đầu | 1.074.984 | 3.225.199 |
| Script 1: sinh dữ liệu / ghi Oracle | 196,2 / 82,4 giây | 537,2 / 44,5 giây |
| Task `full_load` | 151 giây (8 luồng) | 128 giây (4 luồng) |
| `C360_FULL_LOAD` | 147 giây | 293 giây |
| Script 2 ghi vào nguồn | 113,4 giây | 761,4 giây |
| Một lô Near Real-time (tối đa 5.000 khóa) | 16–75 giây | 85–190 giây; sau khi sửa 0,5–9 giây |
| Đối soát trước / sau | 6 / 9 giây | 37 / 42 giây |

**Tài nguyên:** Oracle cao nhất 3,96 / 4 GB RAM, Airflow 3,70 GB lúc Full Load. Dữ liệu chiếm 3,92 GB, trong khi Oracle Free giới hạn 12 GB.

## 3. Khó khăn gặp phải

**Airflow: 5 lượt DAG lỗi trước khi dựng luồng đạt**

| Lượt | Task lỗi | Nguyên nhân |
|---|---|---|
| `c360_danh_muc`, tự chạy theo lịch | `luong_binh_thuong` | Môi trường mới chưa có connector, Kafka Connect trả 404 |
| `c360_doi_soat`, tự chạy theo lịch | `doi_soat` | Mirror còn rỗng nên đối soát `LECH` |
| `c360_khoi_tao`, lần 1 | `dung_connector` | Connector vừa tạo, 121 giây sau mới có trạng thái; code gặp 404 là báo lỗi ngay |
| `c360_khoi_tao`, lần 2 và 3 | `full_load` | Spark bị kill vì hết RAM: container Airflow giới hạn 3 GB |

- Hai DAG có lịch tự chạy vì Airflow tạo ngay lượt của mốc lịch gần nhất khi vừa thấy DAG, dù đã đặt `catchup=False`.
- Lần 4 đạt 9/9 task sau khi nâng RAM của Airflow lên 5 GB trên codespace.

**Near Real-time chậm:** mỗi lô 85–190 giây, C360 cập nhật xong khoảng 16 phút sau lần ghi cuối ở nguồn. Sau Full Load, bảng Mirror chưa có thống kê (Oracle chỉ tự lấy vào ban đêm), nên mỗi lô quét cả 3,19 triệu dòng Mirror thay vì đi index.

**Debezium Source dừng vì `ORA-01368`:** Full Load sinh redo nhanh, 3 nhóm redo 200 MB quay vòng và ghi đè file Debezium đang đọc. Không có cảnh báo, khoảng 40 phút sau mới phát hiện. Lần này không mất dữ liệu vì nguồn không đổi trong lúc đó.

**Dashboard quá 60 giây:** mỗi lần mở tab, Superset query lại trên toàn bộ C360, trong khi Oracle Free chỉ dùng 2 CPU. Dashboard còn tự làm mới mỗi 60 giây nên query cũ chưa xong đã gửi query mới. Tạm nâng thời gian chờ lên 600 giây và tắt tự làm mới thì tab 1 hiện đủ sau 78 giây, tab 2 sau 111 giây, số khớp đối soát.

## 4. Đã sửa

| Vấn đề | Cách sửa | Kết quả thử |
|---|---|---|
| DAG chạy khi luồng chưa dựng | `c360_danh_muc`, `c360_doi_soat` có thêm task đầu `da_khoi_tao`: C360 chưa nạp lần nào thì bỏ qua | Chưa nạp thì các task sau `skipped`; đã nạp mà lệch thì vẫn báo lỗi |
| Lỗi 404 khi tạo connector | `jobs/cdc_connectors.py`: 404 là chưa có trạng thái, chờ tiếp tối đa 180 giây | Giả lập 404 trong 121 giây: chờ rồi đạt |
| Near Real-time chậm | `jobs/full_load.py`: lấy thống kê bảng Mirror sau khi tạo index | Bảng dưới |

Đo lại Near Real-time bằng cách chạy lại Script 2 trên cùng dữ liệu, sau khi lấy thống kê:

| Hạng mục | Trước | Sau |
|---|---|---|
| Một lô (tối đa 5.000 khóa) | 85–190 giây | 0,5–9 giây |
| Lần sửa cuối ở nguồn lên tới C360 | khoảng 16 phút | 16 giây |
| 50.000 người mới lên đủ C360, tính từ lần commit đầu | không đo | 2 phút 7 giây |

Sau lần đo lại, đối soát `DAT`: Nguồn = Mirror 3.324.999 dòng, số công dân 3.025.940 = 3.025.940; 50.900 dòng kết quả mong đợi, sai 0.

Chưa chạy lại cả luồng từ đầu với code mới: thống kê ở lần đo trên được lấy bằng lệnh riêng, còn bước mới trong `full_load.py` mới thử riêng trên bảng Mirror 1,12 triệu dòng.

## 5. Tồn tại
- **RAM của Full Load:** `docker-compose.yml` vẫn đặt Airflow 3 GB, chạy 3 triệu dòng cần 5 GB.
- **CDC:** Source có thể dừng khi redo quay vòng nhanh mà không có cảnh báo. Nếu nguồn thay đổi trong lúc đó thì có thể mất thay đổi.
- **Dashboard:** tab 1 và tab 2 không tải đủ trong 60 giây ở 3 triệu dòng.
- **Chưa kiểm:** `verify_seed.sql` từ mục 5 trở đi; execution plan của API 2 ở 3 triệu dòng.
