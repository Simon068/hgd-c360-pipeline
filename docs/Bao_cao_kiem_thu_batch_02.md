# Báo cáo kiểm thử toàn trình: Batch 02 (1 triệu công dân)

Chạy lại kịch bản kiểm thử toàn trình của Batch 01 ([Bao_cao_kiem_thu.md](Bao_cao_kiem_thu.md)) với dữ liệu lớn gấp 20 lần, để thử tải. Thứ tự như Đề tuần 4: sinh dữ liệu ban đầu → Full Load → bật CDC và Near Real-time → đẩy biến động ở nguồn → kiểm tra Mirror, C360, BI, API; chạy đối soát trước và sau biến động.

- **Dữ liệu:** Script 1 sinh 1.000.000 công dân, thay toàn bộ dữ liệu Batch 01. Script 2 giữ mức mặc định: 50.000 người mới + 9 kịch bản × 100 người.
- **Thời gian chạy:** 26/12/2026, khoảng 09:35–10:26 từ Script 1 đến đối soát sau biến động, sau đó kiểm BI và API.
- **Môi trường:** laptop 15,7 GB RAM, Docker.
- **Kết luận:** mọi bước đều đạt, các phép so khớp giống Batch 01. Thời gian xử lý tăng theo lượng dữ liệu (mục 2). Để đủ RAM, lúc chạy Script 1 và Script 2 phải dừng bớt container (mục 4).

## 1. Tóm tắt

| Bước | Cách chạy | Kết quả |
|---|---|---|
| 1. Sinh dữ liệu ban đầu | Script 1 `generator.seed --persons 1000000 --seed 42` | 1.074.984 dòng, 1.000.000 công dân; `verify_seed.sql` mục 1–4 khớp Script 1 |
| 2. Full Load + CDC + C360 | DAG `c360_khoi_tao` | 9/9 task đạt; Nguồn = Mirror 1.074.984 dòng; C360 976.150 dòng |
| 3. Đối soát trước biến động | DAG `c360_doi_soat` (lần 342) | `DAT`; số công dân 976.150 = 976.150 |
| 4. Đẩy biến động | Script 2 `generator.delta` | 50.000 người mới + 9 kịch bản × 100 người; đúng ở nguồn 100% |
| 5. Cập nhật Mirror, C360 | CDC + job Near Real-time | Lô Near Real-time cuối xong 3 phút 25 giây sau khi Script 2 kết thúc; khớp 50.900 / 50.900 dòng kết quả mong đợi |
| 6. Đối soát sau biến động | DAG `c360_doi_soat` (lần 343) | `DAT`; số công dân 1.024.800 = 1.024.800 |
| 7. BI | View `V_BI_*`, dashboard 3 tab | Tổng = số dòng C360; số dòng từng cờ = đối soát; 3 tab hiện số mới |
| 8. API | 4 API qua `X-API-Key` | 17/17 ca đạt |

## 2. So với Batch 01

| Chỉ số | Batch 01 | Batch 02 |
|---|---|---|
| Công dân / dòng nguồn ban đầu | 50.000 / 53.763 | 1.000.000 / 1.074.984 |
| DAG `c360_khoi_tao` | 106 giây | 393 giây |
| Task `full_load` (Spark 8 luồng) | 14 giây | 151 giây |
| `C360_FULL_LOAD` | 3,2 giây | 147 giây |
| Script 2 ghi vào nguồn | 12,7 giây | 113,4 giây |
| Một lô Near Real-time (tối đa 5.000 khóa) | lâu nhất 3,8 giây | 16–75 giây |
| C360 cập nhật xong, tính từ lúc Script 2 kết thúc | khoảng 1 phút | 3 phút 25 giây |

## 3. Chi tiết

### 3.1 Chuẩn bị
- Dừng cả hai connector trước khi chạy Script 1, như Batch 01.
- Nâng vùng lưu archive log (FRA) từ 10 lên 30 GB (`sql/cdc/01_enable_archivelog.sql`, đổi bằng `ALTER SYSTEM` trên DB đang chạy). Image Oracle đang dùng không có RMAN nên archive log không xóa được theo cách thông thường mà cộng dồn qua các lần chạy; FRA đầy thì Oracle dừng ghi. Trước Batch 02, FRA đã dùng 4,16 / 10 GB.
- `generator/seed.py`: khi ghi bảng nhân khẩu, đổi dòng sang tuple theo từng lô, không dựng cả danh sách 1 triệu tuple cùng lúc.
- Trong lúc chạy Script 1 chỉ để Oracle chạy (dừng Kafka, Connect, Airflow, API, Superset), xong thì bật lại Kafka, Connect, Airflow.

### 3.2 Sinh dữ liệu ban đầu (Script 1)
Sinh dữ liệu 196,2 giây, ghi Oracle 82,4 giây. Bảng nhân khẩu 1.074.984 dòng (1.000.000 `MA_CD`, 285.785 hộ); danh mục như Batch 01 (ĐBHC 15.325, dân tộc 59, quốc tịch 243).

`verify_seed.sql` mới chạy xong mục 1–4, các ca trong đó đều khớp (mục 6):

| Ca | Script 1 | `verify_seed.sql` |
|---|---|---|
| Cặp `(MA_CD, MA_HO_GD)` trùng | – | 0 |
| Dòng của người có nhiều hộ | 124.984 | 124.984 |
| Bị lọc theo `TRANG_THAI_DUYET` | 13.438 + 500 (dòng mới nhất bị lọc) | 13.938 |
| Bị lọc theo `TYPEID` | 13.437 | 13.437 |
| `TYPEID` hợp lệ `TM`, `TD` | 106.046 | 106.046 |
| `MA_TINH` thường trú dạng `034` / `34` / mã tỉnh cũ / trống / sai | 38.704 / 38.591 / 64.344 / 41.938 / 31.393 | 38.704 / 38.591 / 64.344 / 41.938 / 31.393 |

### 3.3 Dựng luồng (DAG `c360_khoi_tao`)
Chạy theo thứ tự Source → Full Load → Sink (design Bước 4). Tổng 393 giây, từ 09:56:40 đến 10:03:12.

| Task | Thời gian | Ghi chú |
|---|---|---|
| `khong_chay_chong`, `tat_near_real_time`, `dung_connector` | 5 giây | |
| `source_doc_lai` | 64 giây | Source đọc lại từ SCN S mới |
| `full_load` | 151 giây | Spark 8 luồng, chụp `AS OF SCN` ≥ S |
| `bat_sink` | 5 giây | |
| `lam_moi_map`, `nap_c360`, `bat_near_real_time` | 151 giây | `C360_FULL_LOAD` 976.150 dòng trong 147 giây |

Kết quả:
- Nguồn = Mirror 1.074.984 dòng, `MINUS` hai chiều 0 / 0; 3 danh mục `MINUS` 0 / 0.
- C360 = view 05 = 976.150 dòng, `MINUS` 0 / 0.
- Queue trống, job Near Real-time đang bật, không có object `INVALID`.

### 3.4 Đẩy biến động (Script 2)
Đọc nguồn và lập kế hoạch 22,4 giây, ghi vào nguồn 113,4 giây, kết thúc lúc 10:17:09. Kết quả C360 mong đợi ghi ra `data/delta_20261226_101709.csv` (50.900 dòng). Cả 10 kịch bản (bảng kịch bản ở mục 2.3 của báo cáo Batch 01) đúng ở nguồn 100/100.

Phần ghi chậm hơn Batch 01 vì bảng nguồn không có index: mỗi câu `UPDATE` / `DELETE` và mỗi câu tự kiểm theo `MA_CD` đều quét toàn bảng 1,1 triệu dòng.

### 3.5 Mirror và C360 sau biến động

| Thời điểm | Sự kiện |
|---|---|
| 10:12:04 | Đối soát lần 342 (trước biến động) |
| 10:14:08 | Lô Near Real-time đầu tiên bắt đầu, lúc Script 2 vẫn đang chạy |
| 10:17:09 | Script 2 kết thúc |
| 10:17:26 | Kiểm lần đầu: Mirror đã khớp nguồn (1.124.884 dòng), Queue còn 31.000 |
| 10:20:34 | Lô Near Real-time cuối cùng xong |
| 10:21:30 | Kiểm: Queue trống, C360 1.024.800 dòng |

- **Sync Log:** 12 lô Near Real-time, tổng 51.000 khóa, 49.450 `MERGE`, 300 `DELETE`, 0 lô lỗi. Các lô chạy trùng lúc Script 2 còn chạy mất 25–75 giây; sau khi Script 2 kết thúc, mỗi lô 16–32 giây.
- **Nội dung:** Nguồn = Mirror 1.124.884 dòng, `MINUS` 0 / 0. C360 = view 05 = 1.024.800 dòng, `MINUS` 0 / 0.
- **So với kết quả mong đợi:** 50.900 dòng của file manifest, sai 0.
- **Số người khớp phép tính:** 976.150 + 48.750 (mới) + 100 (vừa duyệt) − 100 (xóa) − 100 (chuyển trạng thái) = 1.024.800.
- Lần này không đo được Mirror khớp nguồn sau bao nhiêu giây, vì lần kiểm đầu chạy sau khi Script 2 kết thúc và lúc đó Mirror đã khớp.

### 3.6 Đối soát trước và sau biến động
`DHUB.RECON_CHAY` (mẫu 1.000 người), gọi qua DAG `c360_doi_soat`.

| Chỉ tiêu | Lần 342 (trước, 10:12) | Lần 343 (sau, 10:25) |
|---|---|---|
| `SO_DONG` tổng, Nguồn / Mirror | 1.074.984 / 1.074.984 | 1.124.884 / 1.124.884 |
| `SO_DONG` theo từng `MA_TINH` gốc | 202 / 202 nhóm đạt | 202 / 202 nhóm đạt |
| `DO_TRE_GIAY` | 0 | 0 |
| `SO_CONG_DAN`, Mirror / C360 | 976.150 / 976.150 | 1.024.800 / 1.024.800 |
| `NHIEU_HO_MAU` | 1.000 / 1.000 | 1.000 / 1.000 |
| `CON_SOT` | 0 | 0 |
| Thời gian chạy | 6 giây | 9 giây |
| Kết quả lần chạy | `DAT` | `DAT` |

Thống kê chuẩn hóa của lần 343 (trên 1.024.800 dòng C360):

| Cờ | Số dòng | Cờ | Số dòng |
|---|---|---|---|
| `SACH_HOAN_TOAN` | 458.235 | `XA_MO_HO` | 89.918 |
| `KHONG_SO_DINH_DANH` | 205.600 | `NGAY_SINH_LOI` | 61.498 |
| `TINH_LECH_XA` | 166.449 | `SDT_LOI` | 51.273 |
| `XA_KHONG_MAP` | 118.050 | `DAN_TOC_KHONG_MAP` | 30.916 |
| `TINH_KHONG_MAP` | 11.871 | `QUOC_TICH_KHONG_MAP` | 30.609 |

### 3.7 BI
- Tổng `SO_NGUOI` của `V_BI_NHAN_KHAU`, `V_BI_DINH_DANH`, `V_BI_DAN_CU` và `TONG_DONG` của `V_BI_DQ_TINH` đều bằng 1.024.800 = số dòng C360.
- Số dòng từng cờ ở `V_BI_DQ_CO` (9 cờ + `SACH_HOAN_TOAN`) bằng nhóm `CHAT_LUONG` của đối soát lần 343: 10 / 10 khớp.
- `V_BI_SYNC` hiện đủ 12 lô Near Real-time.
- Dashboard chụp sau biến động: tab 1 tổng 1.024.800 công dân (819.200 có định danh 12 số, 123.264 chỉ có CMND 9 số, 82.336 trống hoặc sai định dạng); tab 2 có 458.235 công dân sạch; tab 3 có hàng đợi 0, lô gần nhất xong lúc 10:20:34, đối soát gần nhất lệch 0.

### 3.8 API
Chạy lại đủ 17 ca của mục 2.7 trong báo cáo Batch 01, 17/17 đạt. API 4 đọc hết bằng con trỏ: 1.025 trang, 1.024.800 dòng = số dòng C360 có `SYNC_DATE` cũ hơn 120 giây lúc gọi, không trùng, tăng dần.

## 4. Tài nguyên
- Không container nào bị kill hay khởi động lại: số lần khởi động lại 0, `OOMKilled = false` ở cả 6 container.
- Trong lúc Script 2 chạy thì dừng Airflow, vì Script 2 đọc cả bảng nguồn vào RAM (khoảng 1,2 GB ở 1,07 triệu dòng). Kafka, Connect và job Near Real-time vẫn chạy để CDC bắt thay đổi ngay khi Script 2 ghi.
- RAM đo được: Oracle 2,6–3,5 / 4 GB; Kafka 1,0 / 1,5 GB; Connect 0,9 / 1,5 GB; Airflow 0,7 / 3 GB lúc không chạy Spark. RAM trống của máy thấp nhất 0,3 GB, lúc Script 2 đang chạy.
- Dung lượng sau Batch 02: schema `VSS` 0,39 GB, `DHUB` 0,9 GB (Mirror, C360, Map, log); FRA 6,17 / 30 GB.

## 5. Cách kiểm
- Đếm số dòng, `MINUS` hai chiều (Nguồn ↔ Mirror, C360 ↔ view 05), đối chiếu manifest với C360, gọi 4 API và đối chiếu số của các view BI: dùng script tạm ngoài repo, đọc thẳng DB / API / Superset, giống Batch 01.
- Đối soát dùng `RECON_CHAY` trong repo; kết quả còn lưu ở `DHUB.RECON_KET_QUA` (`RUN_ID` 342, 343).

## 6. Tồn tại
- **`verify_seed.sql`:** mới chạy xong mục 1–4; từ mục 5 trở đi chưa chạy xong (đã dừng sau 15 phút).
- **RAM của Script 2:** Script 2 đọc cả bảng nguồn vào bộ nhớ, nên RAM tăng theo số dòng. Ước tính ở 3 triệu công dân cần khoảng 3,6 GB, máy hiện tại không đủ nếu không dừng thêm container.
- **Index API 2:** chưa đo lại execution plan ở 1 triệu dòng.
