# Báo cáo kiểm thử toàn trình: Batch 03 (3 triệu công dân)

Chạy lại kịch bản kiểm thử toàn trình của Batch 01 và Batch 02 ([Bao_cao_kiem_thu.md](Bao_cao_kiem_thu.md), [Bao_cao_kiem_thu_batch_02.md](Bao_cao_kiem_thu_batch_02.md)) với dữ liệu gấp 3 lần Batch 02. Thứ tự như Batch 02: sinh dữ liệu ban đầu → Full Load → bật CDC và Near Real-time → đẩy biến động ở nguồn → kiểm tra Mirror, C360, BI, API; chạy đối soát trước và sau biến động.

- **Dữ liệu:** Script 1 sinh 3.000.000 công dân. Script 2 giữ mức mặc định như Batch 02: 50.000 người mới + 9 kịch bản × 100 người.
- **Thời gian chạy:** 28/12/2026, giờ Việt Nam. Từ Script 1 đến đối soát sau biến động: khoảng 09:01–11:23. Sau đó kiểm BI, API (11:26–11:50) và chụp lại dashboard (13:35–13:49 và 15:59–16:04).
- **Môi trường:** GitHub Codespaces (4 nhân, 16 GB RAM, Linux, Docker 29.9.2), không phải laptop như Batch 02. Lý do: ở 3 triệu công dân, Script 1 cần khoảng 6,4 GB RAM và Script 2 khoảng 3,6 GB, laptop không đủ nếu vẫn chạy các container. Dữ liệu Oracle đặt ở ổ `/tmp` 118 GB của máy, vì ổ 32 GB còn lại chứa image Docker.
- **Kết luận:**
  - Luồng xử lý đúng ở 3 triệu công dân. Mọi phép so khớp đều đạt: Nguồn ↔ Mirror, C360 ↔ view 05, kết quả mong đợi của Script 2, đối soát, số BI, 17 ca API.
  - Gặp các vấn đề chưa có ở Batch 02 (mục 4):
    - Airflow có 5 lượt DAG lỗi trước khi dựng luồng đạt: DAG theo lịch tự chạy trên môi trường mới, lỗi 404 khi tạo connector lần đầu (cả hai đã sửa, mục 7), Full Load bị kill vì thiếu RAM.
    - Connector Debezium Source dừng vì lỗi `ORA-01368`, không có cảnh báo.
    - Mỗi lô Near Real-time mất 85–190 giây. Đã sửa, đo lại còn 0,5–9 giây (mục 7).
    - Tab 2 và 2 bảng của tab 1 trên dashboard không tải được với cấu hình hiện tại: Superset chỉ chờ mỗi biểu đồ 60 giây và dashboard tự làm mới mỗi 60 giây. Tạm bỏ hai giới hạn này thì cả hai tab hiện đủ sau 78–111 giây.

## 1. Tóm tắt

| Bước | Cách chạy | Kết quả |
|---|---|---|
| 1. Sinh dữ liệu ban đầu | Script 1 `generator.seed --persons 3000000 --seed 42` | 3.225.199 dòng, 3.000.000 công dân; `verify_seed.sql` mục 1–4 khớp Script 1 |
| 2. Full Load + CDC + C360 | DAG `c360_khoi_tao`, `num_partitions` = 4 | Đạt ở lượt chạy tay thứ 4 (mục 4.1); Nguồn = Mirror 3.225.199 dòng; C360 2.928.640 dòng |
| 3. Đối soát trước biến động | DAG `c360_doi_soat` | `DAT`; số công dân 2.928.640 = 2.928.640 |
| 4. Đẩy biến động | Script 2 `generator.delta` | 50.000 người mới + 9 kịch bản × 100 người; đúng ở nguồn 100% |
| 5. Cập nhật Mirror, C360 | CDC + job Near Real-time | Lô Near Real-time cuối xong 5 phút 18 giây sau khi Script 2 kết thúc; khớp 50.900 / 50.900 dòng kết quả mong đợi |
| 6. Đối soát sau biến động | DAG `c360_doi_soat` | `DAT`; số công dân 2.977.290 = 2.977.290 |
| 7. BI | View `V_BI_*`, dashboard 3 tab | Tổng = số dòng C360; số dòng từng cờ = đối soát. Tab 1 và tab 3 hiện số mới; tab 2 và 2 bảng của tab 1 chỉ hiện đủ khi tạm bỏ giới hạn 60 giây (mục 4.3) |
| 8. API | 4 API qua `X-API-Key` | 17/17 ca đạt |

## 2. So với Batch 02

Hai lần chạy khác máy (laptop / Codespaces) và khác số luồng Full Load, nên thời gian chỉ để tham khảo.

| Chỉ số | Batch 02 | Batch 03 |
|---|---|---|
| Công dân / dòng nguồn ban đầu | 1.000.000 / 1.074.984 | 3.000.000 / 3.225.199 |
| Script 1: sinh dữ liệu / ghi Oracle | 196,2 / 82,4 giây | 537,2 / 44,5 giây |
| Task `full_load` | 151 giây (8 luồng) | 128 giây (4 luồng), trong đó bảng nhân khẩu 96,6 giây |
| Task `nap_c360` (`C360_FULL_LOAD`) | 147 giây | 293 giây |
| Script 2 ghi vào nguồn | 113,4 giây | 761,4 giây |
| Một lô Near Real-time (tối đa 5.000 khóa) | 16–75 giây | 85–190 giây |
| C360 cập nhật xong, tính từ lúc Script 2 kết thúc | 3 phút 25 giây | 5 phút 18 giây |
| Đối soát trước / sau | 6 / 9 giây | 37 / 42 giây |

## 3. Chi tiết

### 3.1 Chuẩn bị
- Tạo codespace mới từ nhánh `main`. Tải lên `docker/.env`, 3 file CSV danh mục và driver `ojdbc11.jar` (đối chiếu `.sha1`). Dựng image Airflow, Superset, API.
- Chạy các script SQL theo thứ tự trong `CLAUDE.md`: user, bảng nguồn, Mirror, C360, đối soát, BI, API. Sau đó không có object `INVALID`.
- Bật ARCHIVELOG và supplemental logging (`sql/cdc/01..04`) **sau** Script 1, để 3,2 triệu dòng ghi ban đầu không sinh archive log.
- Trong lúc chạy Script 1 và Script 2 chỉ để chạy các container cần thiết, như Batch 02.

### 3.2 Sinh dữ liệu ban đầu (Script 1)
- Thời gian: sinh dữ liệu 537,2 giây, ghi Oracle 44,5 giây, tổng 9 phút 49 giây. RAM đỉnh 6,4 GB.
- Bảng nhân khẩu: 3.225.199 dòng, gồm 3.000.000 `MA_CD` và 857.631 hộ.
- Danh mục như Batch 02: ĐBHC 15.325, dân tộc 59, quốc tịch 243.

`verify_seed.sql` chạy mục 1–4 (208 giây), các ca trong đó đều khớp:

| Ca | Script 1 | `verify_seed.sql` |
|---|---|---|
| Cặp `(MA_CD, MA_HO_GD)` trùng / hộ không có đúng 1 chủ hộ | – | 0 / 0 |
| Dòng của người có nhiều hộ | 375.199 | 375.199 |
| Bị lọc theo `TRANG_THAI_DUYET` | 40.315 + 1.500 (dòng mới nhất bị lọc) | 41.815 |
| Bị lọc theo `TYPEID` | 40.315 | 40.315 |
| `TYPEID` hợp lệ `TM`, `TD` | 318.551 | 318.551 |
| `MA_TINH` thường trú dạng `034` / `34` / mã tỉnh cũ / trống / sai | 116.256 / 115.649 / 193.145 / 124.554 / 93.878 | 116.256 / 115.649 / 193.145 / 124.554 / 93.878 |
| `MA_TINH` liên hệ và khai sinh, 14 ca | | khớp cả 14 |

### 3.3 Dựng luồng (DAG `c360_khoi_tao`)
Lượt chạy đạt bắt đầu 09:48:30, kết thúc 09:59:20. Trước đó có 3 lượt chạy tay lỗi. Trong chính lượt đạt, lần thử đầu của `full_load` cũng bị kill, phải chờ thử lại 2 phút (mục 4.1).

| Task | Thời gian | Ghi chú |
|---|---|---|
| `khong_chay_chong`, `tat_near_real_time`, `dung_connector` | 10 giây | |
| `source_doc_lai` | 64 giây | Source đọc lại từ SCN S mới |
| `full_load` (lần thử đạt) | 128 giây | Spark 4 luồng; bảng nhân khẩu 96,6 giây, tạo lại Unique Index 13,5 giây |
| `bat_sink`, `lam_moi_map` | 5 giây | |
| `nap_c360` | 293 giây | `C360_FULL_LOAD` 2.928.640 dòng |

Kết quả:
- Nguồn = Mirror 3.225.199 dòng, `MINUS` hai chiều 0 / 0; 3 danh mục `MINUS` 0 / 0.
- C360 = view 05 = 2.928.640 dòng, `MINUS` 0 / 0.
- Queue trống, job Near Real-time đang bật, không có object `INVALID`.

### 3.4 Đẩy biến động (Script 2)
- Thời gian: đọc nguồn và lập kế hoạch 66,7 giây, ghi vào nguồn 761,4 giây, sau đó tự kiểm ở nguồn. Tổng 24 phút 42 giây, kết thúc lúc 11:06:11.
- RAM đỉnh 3,57 GB.
- Kết quả C360 mong đợi ghi ra `data/delta_20261228_040610.csv` (50.900 dòng).
- Cả 10 kịch bản đúng ở nguồn 100/100.

Phần ghi và phần tự kiểm chậm vì bảng nguồn không có index: mỗi câu `UPDATE` / `DELETE` / `COUNT` theo `MA_CD` đều quét toàn bảng 3,2 triệu dòng, khoảng 0,6 giây một câu.

### 3.5 Mirror và C360 sau biến động

| Thời điểm | Sự kiện |
|---|---|
| 10:41:29 | Script 2 bắt đầu |
| 10:42:49 | Nguồn có thêm 50.000 người mới |
| 10:43:03 | Lô Near Real-time đầu tiên bắt đầu |
| 10:44:38 | Mirror khớp số dòng nguồn (3.275.199), khoảng 2 phút sau khi người mới được ghi |
| khoảng 10:55 | Script 2 ghi xong, chuyển sang tự kiểm ở nguồn |
| 11:06:11 | Script 2 kết thúc; Mirror đã khớp nguồn (3.275.099 dòng), Queue còn 15.373 |
| 11:11:29 | Lô Near Real-time cuối cùng xong |
| 11:11:42 | Queue trống, C360 2.977.290 dòng |

- **Sync Log:** 12 lô Near Real-time, tổng 51.000 khóa, 49.450 `MERGE`, 300 `DELETE`, 0 lô lỗi. Mỗi lô mất 85–190 giây. Lô chỉ có 627 khóa cũng mất khoảng 3 phút, nên thời gian một lô phụ thuộc vào kích thước bảng nhiều hơn số khóa. Nguyên nhân và kết quả đo lại ở mục 7.
- **Nội dung:** Nguồn = Mirror 3.275.099 dòng, `MINUS` 0 / 0. C360 = view 05 = 2.977.290 dòng, `MINUS` 0 / 0.
- **So với kết quả mong đợi:** 50.900 dòng của file manifest, sai 0.
- **Số người khớp phép tính:** 2.928.640 + 48.750 (mới) + 100 (vừa duyệt) − 100 (xóa) − 100 (chuyển trạng thái) = 2.977.290.

### 3.6 Đối soát trước và sau biến động
`DHUB.RECON_CHAY` (mẫu 1.000 người), gọi qua DAG `c360_doi_soat`.

| Chỉ tiêu | Trước (10:09) | Sau (11:22) |
|---|---|---|
| `SO_DONG` tổng, Nguồn / Mirror | 3.225.199 / 3.225.199 | 3.275.099 / 3.275.099 |
| Nhóm `NGUON_MIRROR` (tổng + từng `MA_TINH` gốc + độ trễ) | 204 / 204 chỉ tiêu đạt | 204 / 204 chỉ tiêu đạt |
| `DO_TRE_GIAY` | 0 | 0 |
| `SO_CONG_DAN`, Mirror / C360 | 2.928.640 / 2.928.640 | 2.977.290 / 2.977.290 |
| `CON_SOT` | 0 | 0 |
| Thời gian chạy | 37 giây | 42 giây |
| Kết quả lần chạy | `DAT` | `DAT` |

Thống kê chuẩn hóa của lần sau biến động (trên 2.977.290 dòng C360):

| Cờ | Số dòng | Cờ | Số dòng |
|---|---|---|---|
| `SACH_HOAN_TOAN` | 1.329.944 | `XA_MO_HO` | 259.463 |
| `KHONG_SO_DINH_DANH` | 598.612 | `NGAY_SINH_LOI` | 179.015 |
| `TINH_LECH_XA` | 483.830 | `SDT_LOI` | 149.189 |
| `XA_KHONG_MAP` | 343.193 | `QUOC_TICH_KHONG_MAP` | 89.698 |
| `TINH_KHONG_MAP` | 34.308 | `DAN_TOC_KHONG_MAP` | 89.111 |

### 3.7 BI
- Tổng `SO_NGUOI` của `V_BI_NHAN_KHAU`, `V_BI_DINH_DANH`, `V_BI_DAN_CU` và `TONG_DONG` của `V_BI_DQ_TINH` đều bằng 2.977.290 = số dòng C360.
- Số dòng từng cờ ở `V_BI_DQ_CO` (9 cờ + `SACH_HOAN_TOAN`) bằng nhóm `CHAT_LUONG` của đối soát sau biến động: 10 / 10 khớp.
- `V_BI_SYNC` hiện đủ 12 lô Near Real-time.
- Dashboard với cấu hình hiện tại (chụp lúc 13:42–13:49, khi không có việc khác chạy):
  - **Tab 1:** tổng 2.977.290 công dân, gồm 2.378.678 có định danh 12 số, 358.951 chỉ có CMND 9 số, 239.661 trống hoặc sai định dạng. Hai biểu đồ hiện đủ. Hai bảng tổng hợp theo tỉnh và theo xã không hiện dữ liệu.
  - **Tab 2:** ô đầu tiên báo `Timeout error`, các ô và biểu đồ còn lại không hiện dữ liệu (mục 4.3).
  - **Tab 3:** hiện đủ. Hàng đợi 0, lô gần nhất xong lúc 11:11:29, 0 lô lỗi, đối soát gần nhất lệch 0. Lịch sử đối soát có thêm 3 lần "Lệch" lúc 09:23, 09:28, 09:33: đó là lượt `c360_doi_soat` tự chạy khi Mirror còn rỗng (mục 4.1, lượt 2).

### 3.8 API
Chạy lại đủ 17 ca của mục 2.7 trong báo cáo Batch 01, 17/17 đạt (11:29–11:50). API 4 đọc hết bằng con trỏ: 2.978 trang, 2.977.290 dòng. Số dòng này bằng số dòng C360 có `SYNC_DATE` cũ hơn 120 giây lúc gọi; không có dòng trùng và các dòng tăng dần.

## 4. Sự cố trong lúc chạy

### 4.1 Airflow: 5 lượt DAG lỗi
Trước lượt `c360_khoi_tao` đạt (mục 3.3), Airflow có 5 lượt DAG kết thúc `failed`:

| # | DAG, lượt | Thời gian | Task lỗi | Nguyên nhân |
|---|---|---|---|---|
| 1 | `c360_danh_muc`, lượt theo lịch 00:30 | 09:22:50–09:25:12 | `luong_binh_thuong` (2 lần thử) | HTTP 404 khi đọc trạng thái `mirror-sink`: chưa tạo connector |
| 2 | `c360_doi_soat`, lượt theo lịch 01:00 | 09:22:50–09:33:12 | `doi_soat` (3 lần thử: 09:23, 09:28, 09:33) | Mirror còn rỗng nên đối soát `LECH`, lệch 3.225.199 dòng |
| 3 | `c360_khoi_tao`, chạy tay lần 1 | từ 09:25:28 | `dung_connector` (2 lần thử) | HTTP 404 `No status found for connector mirror-sink` |
| 4 | `c360_khoi_tao`, chạy tay lần 2, 8 luồng | 09:33:20–09:38:32 | `full_load` (2 lần thử); 4 task sau `upstream_failed` | Spark bị kill vì hết RAM |
| 5 | `c360_khoi_tao`, chạy tay lần 3, 4 luồng | 09:41:54–09:46:00 | `full_load` (2 lần thử); 4 task sau `upstream_failed` | Spark bị kill vì hết RAM |

Lượt chạy tay lần 4 (09:48:30) đạt 9/9 task, sau khi nâng giới hạn RAM giữa 2 lần thử của `full_load`.

**Lượt 1, 2: DAG theo lịch tự chạy trên môi trường mới**
- Compose đặt `AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION = False`, còn hai DAG có lịch đặt `catchup=False`. Vì vậy, lần đầu thấy DAG, Airflow tạo ngay lượt của mốc lịch gần nhất: 00:30 và 01:00 ngày 28/12. Lúc đó luồng chưa được dựng: chưa có connector, Mirror rỗng.
- `c360_danh_muc` dừng ở bước kiểm `luong_binh_thuong`, trước khi đụng tới dữ liệu. Nhưng thông báo lỗi là HTTP 404 thô, không phải câu `Luong chua binh thuong` của DAG, vì `jobs/cdc_connectors.py` (`state()`) ném lỗi khi connector chưa tồn tại.
- `c360_doi_soat` chạy đối soát trên Mirror rỗng và ghi 3 lần `LECH` vào `RECON_RUN`. 3 dòng này hiện trong lịch sử đối soát ở tab 3 dashboard.
- Trên laptop không gặp chuyện này, vì Airflow đã chạy từ trước đó và các lượt theo lịch đã có.

**Lượt 3: lỗi 404 khi tạo connector lần đầu**
- Trên môi trường mới chưa có connector. `jobs/cdc_connectors.py` (`stop()`) tạo connector ở trạng thái `STOPPED` rồi đọc trạng thái ngay, trong khi Kafka Connect chưa ghi trạng thái vì đang rebalance.
- Connector được tạo lúc 09:25:35, nhưng tới 09:27:36 Kafka Connect mới ghi trạng thái. Cả 2 lần thử của task đều gặp 404.
- Các lượt sau đạt bước này, vì connector đã có ở trạng thái `STOPPED`.

**Lượt 4, 5 và lần thử đầu của lượt đạt: Full Load bị kill vì thiếu RAM**
- Task `full_load` chạy Spark ngay trong container Airflow (giới hạn 3 GB, `spark.driver.memory` 2 GB). Ở 3 triệu dòng, Spark bị kill (`OOMKilled`) khoảng 10–60 giây sau khi bắt đầu ghi bảng nhân khẩu, ở cả 8 luồng lẫn 4 luồng. Log task chỉ báo `Py4JNetworkError: Answer from Java side is empty`; nguyên nhân thật đọc được ở `docker inspect`.
- Airflow dùng 1,1 GB ngay sau khi khởi động, và 2,0 GB sau vài lượt chạy, vì các worker LocalExecutor rảnh vẫn giữ RAM. Khởi động lại Airflow trước lượt chạy tay lần 4 đưa RAM về 1,1 GB, nhưng lần thử đầu của `full_load` vẫn bị kill.
- Nâng giới hạn RAM của container Airflow lên 5 GB bằng `docker update` trên codespace, không sửa `docker-compose.yml`. Lần thử lại đạt; container dùng cao nhất 3,70 GB.
- Ở Batch 02 (1 triệu dòng), tổng này vẫn nằm dưới 3 GB.

### 4.2 Debezium Source dừng vì `ORA-01368`
- Lúc 09:53:52, giữa lúc Full Load ghi vào Mirror, task của `vss-source` chuyển `FAILED` với lỗi `ORA-01368: Redo log file header mismatch`.
- Nguyên nhân: Full Load và `C360_FULL_LOAD` sinh redo nhanh, nên 3 nhóm redo 200 MB quay vòng và ghi đè file mà LogMiner đang đọc.
- Không có cảnh báo; lỗi được phát hiện lúc 10:34 khi kiểm trạng thái connector.
- Đã khởi động lại task. Offset đã lưu vẫn ở trạng thái chụp chưa xong (chưa phát sự kiện nào), nên Debezium chụp `no_data` lại và đọc từ SCN hiện tại, bỏ qua khoảng từ S đến lúc khởi động lại.
- Lần này không mất thay đổi: trong khoảng đó bảng nguồn không đổi, và `MINUS` Nguồn ↔ Mirror trước khi khởi động lại là 0 / 0. Nếu nguồn có thay đổi trong khoảng đó, Mirror sẽ thiếu những thay đổi ấy mà phép đối soát số dòng có thể không phát hiện ra.

### 4.3 Dashboard không tải được trong 60 giây
Superset dừng chờ mỗi biểu đồ sau 60 giây và báo `Timeout error`, nhưng câu query trên Oracle vẫn chạy tiếp tới hết. Dashboard không dùng cache (`NullCache` trong `docker/superset/superset_config.py`), nên mỗi lần mở tab đều query lại. Ngoài ra dashboard tự làm mới mỗi 60 giây (`refresh_frequency: 60`): trình duyệt hủy các request đang chờ rồi gửi lại từ đầu. Vì vậy query cần hơn 60 giây không bao giờ kịp hiện, còn query cũ vẫn chạy tiếp trên Oracle và dồn lại.

- **11:41–11:44, lúc bộ 17 ca API đang chạy:** mọi biểu đồ ở tab 2 và tab 3 báo `Timeout error`. Ở tab 3, cả các ô đọc view nhỏ cũng bị, vì phải chờ CPU sau các query nặng.
- **13:35, không có việc khác chạy:** vẫn `Timeout error`, vì query của các lần mở trước chưa xong: 17 phiên của `BI_RO` cùng chờ CPU (`resmgr:cpu quantum`). Oracle Free chỉ dùng 2 CPU.
- **Sau khi các phiên đó chạy xong, mở riêng từng tab:**
  - tab 3 hiện đủ;
  - tab 1 hiện 4 ô số và 2 biểu đồ, còn 2 bảng không hiện dữ liệu;
  - tab 2 có ô đầu báo `Timeout error`, phần còn lại không hiện dữ liệu.
- **15:59–16:04, chạy thử khi tạm bỏ giới hạn:** trên codespace, nâng thời gian chờ của Superset lên 600 giây và tắt tự làm mới, mở từng tab khi không có việc khác. Tab 2 hiện đủ 7 biểu đồ sau khoảng 111 giây, tab 1 hiện đủ 8 biểu đồ và bảng sau khoảng 78 giây. Số trên màn hình khớp đối soát: 2.977.290 công dân, 1.329.944 sạch hoàn toàn, số dòng của cả 9 cờ. Chụp xong đã trả cấu hình về như cũ; repo không đổi.

Thời gian chạy riêng từng view, mỗi view một câu `COUNT(*)` khi không có việc khác:

| View | Thời gian | View | Thời gian |
|---|---|---|---|
| `V_BI_DQ_TINH_CO` | 15,0 giây | `V_BI_DINH_DANH` | 2,3 giây |
| `V_BI_DQ_CO` | 12,0 giây | `V_BI_DQ_TINH` | 0,8 giây |
| `V_BI_DAN_CU` | 7,1 giây | `V_BI_SYNC`, `V_BI_QUEUE`, `V_BI_RECON` | dưới 0,05 giây |
| `V_BI_NHAN_KHAU` | 3,8 giây | | |

Theo `V$SQL`, mỗi query của một biểu đồ cần 12–26 giây CPU. Khi một tab mở 8–10 biểu đồ cùng lúc trên 2 CPU, thời gian trung bình mỗi query lên 79–206 giây, vượt mốc 60 giây. Tab 3 đọc các view nhỏ nên không bị.

## 5. Tài nguyên
- **RAM các container:** Oracle 3,61 GB lúc dựng luồng, cao nhất 3,96 / 4 GB lúc Script 2 và Near Real-time chạy cùng lúc; Kafka 0,50 / 1,5 GB; Connect 1,13 / 1,5 GB. Oracle, Kafka, Connect, Superset, API không bị kill, số lần khởi động lại 0.
- **Airflow:** xem mục 4.1.
- **RAM trống của máy:** thấp nhất 5,0 GB, lúc Script 2 chạy.
- **Dung lượng sau khi chạy:**
  - schema `VSS` 1,13 GB, `DHUB` 2,58 GB;
  - datafile ngoài `SYSTEM`, `SYSAUX`, undo: 3,92 GB, trần của Oracle Free là 12 GB;
  - FRA 4,38 / 30 GB (30 file).

## 6. Cách kiểm
- Đếm số dòng, `MINUS` hai chiều (Nguồn ↔ Mirror, C360 ↔ view 05), đối chiếu manifest với C360, gọi 4 API và đối chiếu số của các view BI: dùng script tạm ngoài repo, đọc thẳng DB / API / Superset, giống Batch 02.
- Đối soát dùng `RECON_CHAY` trong repo. DB của lần chạy này nằm trên codespace và sẽ bị xóa cùng codespace; số liệu được ghi lại trong báo cáo này.
- Ảnh dashboard đính kèm ở mô tả PR; ảnh đủ của tab 1 và tab 2 chụp khi tạm bỏ giới hạn 60 giây (mục 4.3).

## 7. Đã sửa sau lần chạy
- **DAG theo lịch tự chạy trên môi trường mới (mục 4.1, lượt 1, 2):** `c360_danh_muc` và `c360_doi_soat` có thêm task đầu `da_khoi_tao`: C360 chưa nạp thành công lần nào thì bỏ qua các task sau. Đã nạp rồi mà lệch thì vẫn báo lỗi.
- **Lỗi 404 khi tạo connector lần đầu (mục 4.1, lượt 3):** `stop()` trong `jobs/cdc_connectors.py` coi 404 là chưa có trạng thái và chờ tiếp, thời gian chờ tăng từ 120 lên 180 giây.
- **Cách thử:** hai DAG chạy trên Airflow tạm với DB giả lập, cả trường hợp chưa nạp và đã nạp nhưng lệch; `stop()` chạy với Kafka Connect giả lập trả 404 trong 121 giây. Chưa dựng lại toàn luồng trên một môi trường mới.
- **Near Real-time chậm (mục 3.4):** sau Full Load, bảng Mirror chưa có thống kê (Oracle chỉ tự lấy vào ban đêm), nên Oracle quét và sắp xếp cả 3,19 triệu dòng Mirror cho mỗi lô thay vì đi index. `jobs/full_load.py` có thêm bước lấy thống kê bảng Mirror sau khi tạo index.

Đo lại Near Real-time trên cùng dữ liệu, sau khi lấy thống kê (28/12, 16:49–17:16):

| Hạng mục | Chưa có thống kê | Có thống kê |
|---|---|---|
| `MERGE` + `DELETE` của 1 lô 5.000 khóa, chạy riêng rồi `ROLLBACK` | 90,6 giây | 3,7 giây |
| Một lô trong lúc Script 2 đang ghi | 85–190 giây | 0,5–9 giây (12 lô, 51.000 khóa, 0 lô lỗi) |
| 50.000 người mới lên đủ C360, tính từ lần commit đầu ở nguồn | – | 2 phút 7 giây |
| Lô sửa / xóa cuối lên C360, tính từ lần sửa cuối ở nguồn | khoảng 16 phút | 16 giây |

- Script 2 chạy lại ở mức mặc định (50.000 người mới, 9 kịch bản × 100 người), đúng ở nguồn 100%.
- Đối soát sau đó `DAT`: Nguồn = Mirror 3.324.999 dòng, C360 3.025.940 = 3.025.940 công dân. 50.900 dòng kết quả mong đợi của Script 2: sai 0.
- Ở lần đo này, thống kê được lấy bằng lệnh riêng trên codespace. Bước mới trong `full_load.py` đã chạy thử trên bảng Mirror 1,12 triệu dòng ở laptop (6,6 giây); chưa chạy lại cả Full Load 3 triệu dòng với code mới.

## 8. Tồn tại
- **RAM của Full Load:** container Airflow 3 GB không đủ ở 3 triệu dòng (mục 4.1, lượt 4, 5).
- **CDC:** Source có thể dừng khi redo quay vòng nhanh, và khi dừng thì không có cảnh báo. Nếu khởi động lại trước sự kiện đầu tiên, Source đọc lại từ SCN hiện tại (mục 4.2).
- **Dashboard:** ở 3 triệu dòng trên Oracle Free 2 CPU, các biểu đồ đọc view chất lượng dữ liệu và 2 bảng theo địa bàn không tải xong trong 60 giây, và việc tự làm mới mỗi 60 giây làm query dồn lại (mục 4.3).
- **`verify_seed.sql`:** mới chạy mục 1–4, như Batch 02.
- **Index API 2:** chưa đo lại execution plan ở 3 triệu dòng.
