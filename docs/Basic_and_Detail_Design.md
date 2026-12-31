# Basic & Detail Design — Pipeline HGD → C360 → BI & API

Cập nhật: 28/12.

---

# 1. BASIC DESIGN

## 1.1 Tổng quan

| Tầng | Phạm vi | Vai trò | Khóa |
|---|---|---|---|
| **Nguồn** | schema `VSS` | DB nghiệp vụ, dữ liệu do Script 1 / Script 2 sinh | Không có khóa chính |
| **Mirror** | `DHUB.MIR_VSS_*` | Đủ số dòng như nguồn. Bảng nhân khẩu chỉ giữ 23 / 111 cột mà C360 dùng, nhận Full Load + CDC; 3 danh mục đủ cột, chỉ nhận Full Load | `(MA_CD, MA_HO_GD)` |
| **C360** | `DHUB.C360_*` | Dữ liệu chuẩn hóa, mỗi công dân 1 dòng, gắn `DQ_FLAGS` | `MA_CD` |
| **Khai thác** | `RECON_*`, `V_BI_*`, API | Đối soát 3 tầng, Dashboard BI, REST API | – |

Luồng chính:
- **Khởi tạo:** Spark Full Load Nguồn → Mirror → làm mới Map danh mục → `C360_FULL_LOAD`.
- **Gần thời gian thực:** Debezium đọc redo log → Kafka → Sink ghi Mirror → trigger ghi `MA_CD` vào Queue → job mỗi phút `MERGE` / `DELETE` C360.
- **Điều phối (Airflow):** `c360_khoi_tao` (chạy tay), `c360_danh_muc` (00:30), `c360_doi_soat` (01:00 hoặc chạy tay).

## 1.2 Kiến trúc tổng thể

![Kiến trúc tổng thể pipeline HGD → C360](images/kien_truc_tong_the.svg)

Cập nhật 28/12 (thêm bảng kết quả đối soát và đường cảnh báo), chia 5 tầng: Nguồn (VSS và 2 script sinh dữ liệu), Truyền tải (CDC và Full Load), Mirror, C360, Phục vụ và kiểm soát (BI, API, đối soát). Airflow nằm ngoài các tầng, chỉ điều khiển các bước nạp lại và gọi đối soát (Bước 8). Nhân khẩu và danh mục tách ô riêng vì đi hai đường: nhân khẩu qua CDC, danh mục chỉ qua Full Load.

| Đường nối | Nghĩa |
|---|---|
| Xanh lá, liền | Dữ liệu chạy liên tục: redo log → Source → Kafka → Sink → Mirror → view 05 → job Near Real-time → C360 |
| Hồng, nét đứt | Tín hiệu: trigger trên Mirror ghi `MA_CD` vào Queue, job lấy theo lô; cảnh báo đối soát `LECH` / `LOI` về Airflow |
| Tím, nét đứt | Nạp lại toàn bộ: Full Load Nguồn → Mirror, `C360_FULL_LOAD`. Riêng cạnh ghi "đọc": BI và Airflow đọc kết quả đối soát |
| Xám, liền | Script ghi vào nguồn, đọc danh mục, BI / API đọc C360, đối soát đếm 3 tầng, Airflow điều khiển |

Đối soát ghi kết quả vào `RECON_RUN` (mỗi lần chạy 1 dòng) và `RECON_KET_QUA` (mỗi chỉ tiêu 1 dòng). Khi có `LECH` hoặc `LOI`, task đối soát trên Airflow báo lỗi và thử lại, sau đó người vận hành xử lý tay: không tự chạy Full Load, không tự chặn BI / API. Phạm vi đối soát là bảng nhân khẩu và thống kê cờ `DQ_FLAGS`, chưa gồm 3 bảng danh mục.

## 1.3 Công nghệ

| Thành phần | Công nghệ | Ghi chú |
|---|---|---|
| DB nguồn và đích | Oracle 26ai Free, PDB `FREEPDB1` | Docker, giờ Việt Nam, giới hạn 4 GB |
| Sinh dữ liệu | Python 3.11 | `seed.py`, `delta.py` |
| Full Load | PySpark 3.5 + JDBC (`ojdbc11.jar`) | Đọc song song theo `ORA_HASH(MA_CD, n-1)` |
| CDC | Debezium 3.7.1 + Kafka 3.7.1 | Profile `cdc`; Kafka UI ở profile `ui` |
| C360 | SQL / PL/SQL | Job `DBMS_SCHEDULER` mỗi phút |
| Đối soát | PL/SQL `RECON_CHAY` | Airflow chạy 01:00 hằng ngày |
| BI | Apache Superset 6.1 | Profile `bi`, user chỉ đọc `BI_RO` |
| API | FastAPI + uvicorn + `oracledb` | Profile `api`, 256 MB, cổng 8000 |
| Điều phối | Airflow 3.4.1 + JRE 17 | Profile `airflow`, LocalExecutor, tối đa 8 GB |
| Hạ tầng | Docker Compose | Kafka, Connect, Superset giới hạn 1,5 GB mỗi container |

## 1.4 Cấu trúc thư mục

```
hgd-c360-pipeline/
├── docker/                           # [Bước 1] Hạ tầng
│   ├── connect/
│   │   ├── vss-source.json           # Debezium Source đọc redo bảng nhân khẩu
│   │   ├── mirror-sink.json          # JDBC Sink: upsert / delete vào Mirror
│   │   ├── ThayGiaTriTrong.java      # Mã hộ để trống ở nguồn → "-" ở Mirror
│   │   └── Dockerfile                # Debezium Connect + ThayGiaTriTrong
│   ├── superset/                     # Dockerfile, superset_config.py, start.sh, dashboard/
│   ├── airflow/                      # Dockerfile (Airflow + JRE 17), requirements.txt
│   ├── docker-compose.yml            # Oracle + profile: cdc, ui, bi, api, airflow
│   └── .env                          # Bí mật (không push Git); mẫu biến ở .env.example
│
├── generator/                        # [Bước 2] Sinh dữ liệu
│   ├── config.py                     # Tỷ lệ dữ liệu bẩn & check_distributions()
│   ├── db.py                         # Đọc docker/.env, kết nối VSS ("src") / DHUB ("dst"), ghi theo lô
│   ├── catalogs.py                   # Đọc 3 CSV danh mục thật + thêm 2 ca xã mơ hồ
│   ├── citizens.py                   # Sinh người sạch, nhân bản đa hộ, gán trạng thái lọc
│   ├── anomalies.py                  # Biến giá trị đúng thành các dạng lỗi theo đề
│   ├── seed.py                       # Script 1: TRUNCATE 4 bảng nguồn rồi nạp lại
│   └── delta.py                      # Script 2: 9 kịch bản + lô người mới -> data/delta_<ts>.csv
│
├── jobs/                             # Job xử lý Python
│   ├── full_load.py                  # [Bước 3] Full Load Nguồn -> Mirror bằng Spark
│   └── cdc_connectors.py             # apply, status, stop, resume, reset-offsets, skip-to-end
│
├── sql/
│   ├── source/                       # [Bước 2] Nguồn VSS
│   │   ├── 00_create_users.sql       # Tạo user VSS, DHUB (chạy bằng SYS)
│   │   ├── 01_vss_tables.sql         # 4 bảng nguồn; nhân khẩu PARTITION BY RANGE (MA_TINH)
│   │   ├── 02_grants.sql             # Cấp quyền DHUB đọc 4 bảng nguồn
│   │   ├── verify_source.sql         # Kiểm tra cấu trúc 4 bảng
│   │   └── verify_seed.sql           # Đếm lại từng ca dữ liệu bẩn, đối chiếu log seed.py
│   │
│   ├── cdc/                          # [Bước 4] Chuẩn bị Oracle cho CDC, chạy / as sysdba
│   │   ├── 01_enable_archivelog.sql
│   │   ├── 02_resize_redo_logs.sql
│   │   ├── 03_debezium_user.sql
│   │   └── 04_table_supplemental_log.sql
│   │
│   ├── mirror/                       # [Bước 3] Vùng Mirror trên DHUB
│   │   └── 01_mirror_tables.sql      # 4 bảng MIR_VSS_*, bảng nhân khẩu giữ 23 cột C360 dùng
│   │
│   ├── c360/                         # [Bước 5] Xử lý & đồng bộ C360
│   │   ├── 01_dm_views.sql           # View tỉnh / xã đang hiệu lực
│   │   ├── 02_map_tables.sql         # 2 bảng Map mã gốc -> mã hiện hành
│   │   ├── 03_refresh_map.sql        # Thủ tục C360_REFRESH_MAP
│   │   ├── 04_v_nhankhau_hop_le.sql  # Lọc nghiệp vụ + khử trùng
│   │   ├── 05_v_chuan_hoa.sql        # Chuẩn hóa dữ liệu + DQ_FLAGS
│   │   ├── 06_c360_table.sql         # Bảng đích C360_THONG_TIN_CA_NHAN
│   │   ├── 07_queue_control_log.sql  # Queue, hồ sơ lỗi, Sync Control, Sync Log
│   │   ├── 08_trigger_mirror.sql     # Trigger đẩy thay đổi từ Mirror -> Queue
│   │   ├── 09_full_load.sql          # C360_FULL_LOAD
│   │   └── 10_near_real_time.sql     # C360_NEAR_REAL_TIME + job/phút; C360_XEP_LAI_THEO_NGAY
│   │
│   ├── recon/                        # [Bước 6] Đối soát dữ liệu
│   │   ├── 01_recon_tables.sql       # RECON_RUN, RECON_KET_QUA
│   │   └── 02_recon_procedure.sql    # Thủ tục đối soát RECON_CHAY, nạp bù MIRROR_NAP_BU
│   │
│   ├── bi/                           # [Bước 7.1] Tầng BI
│   │   ├── 00_bi_user.sql            # User chỉ đọc BI_RO
│   │   ├── 01_bi_views.sql           # 5 view V_BI_* ban đầu
│   │   └── 02_bi_views_bo_sung.sql   # 4 view V_BI_* cho dashboard chính
│   │
│   └── api/                          # [Bước 7.2] Tầng DB cho REST API
│       ├── 00_api_user.sql           # User kết nối của API
│       ├── 01_c360_indexes.sql       # 4 index tối ưu truy vấn trên C360
│       └── 02_api_tables.sql         # API_KEY, API_AUDIT_LOG
│
├── api/                              # [Bước 7.2] REST API
│   ├── main.py                       # 4 endpoint API + middleware audit
│   ├── queries.py                    # Câu lệnh SQL cho 4 API
│   ├── auth.py                       # Xác thực X-API-Key (SHA-256) + phân quyền scope
│   ├── audit.py                      # Ghi Audit Log bất đồng bộ theo lô
│   ├── db.py                         # Connection pool
│   ├── config.py                     # Cấu hình đọc từ biến môi trường
│   ├── dang_ky_key.py                # Script đăng ký API key
│   └── Dockerfile
│
├── airflow/
│   └── dags/                         # [Bước 8] Điều phối luồng
│       ├── _c360.py                  # Hàm và task dùng chung
│       ├── c360_khoi_tao.py          # Dựng lại toàn bộ luồng (chạy thủ công)
│       ├── c360_danh_muc.py          # Đồng bộ danh mục (00:30 hằng ngày)
│       └── c360_doi_soat.py          # Đối soát dữ liệu (01:00 hằng ngày)
│
├── docs/                             # Tài liệu & báo cáo
│   ├── Basic_and_Detail_Design.md
│   ├── Tasks_sprint.md
│   ├── Bao_cao_kiem_thu.md           # Kiểm thử toàn trình Batch 01 (50.000 công dân)
│   ├── Bao_cao_kiem_thu_batch_02.md  # Kiểm thử toàn trình Batch 02 (1 triệu công dân)
│   ├── Bao_cao_kiem_thu_batch_03.md  # Kiểm thử toàn trình Batch 03 (3 triệu công dân)
│   ├── report.md                     # Báo cáo rủi ro
│   └── images/                       # Sơ đồ kiến trúc
│
├── jars/                             # ojdbc11.jar (không push Git)
├── data/                             # Manifest của Script 2 (không push Git)
└── requirements.txt                  # Thư viện Python cho môi trường venv
```

## 1.5 Quyết định thiết kế chính

| Quyết định | Lý do | Ở đâu |
|---|---|---|
| Mirror bảng phẳng, không partition | Mọi truy cập Mirror theo `MA_CD`; `MA_TINH` bẩn, nguồn chỉ có partition `P_DEFAULT` | Bước 3 |
| Unique Index tạo sau khi nạp | Ghi vào bảng không có index nhanh hơn | Bước 3 |
| Thứ tự Source → Full Load → Sink | Không mất, không trùng thay đổi giữa bản chụp và CDC | Bước 4 |
| Trigger chỉ ghi `MA_CD` vào Queue | Không làm chậm Sink | Bước 5 |
| Một view chuẩn hóa (05) cho cả Full Load và Near Real-time | Hai cách nạp không lệch logic (Đề Phần 2 mục 5) | Bước 5 |
| Đối soát tính lại độc lập, không dùng view 04 / 05 | View sai thì đối soát vẫn bắt được | Bước 6 |
| BI đọc View trên 2 bảng tổng hợp `C360_TH_*` | Không phải đếm lại C360 mỗi lần mở dashboard. Hai bảng được cập nhật cùng transaction với C360 nên không cần job làm mới, số luôn khớp | Bước 5, Bước 7.1 |
| API 4 chỉ trả dòng cũ hơn 120 giây | Con trỏ không vượt qua lô chưa commit | Bước 7.2 |
| Audit Log ghi bất đồng bộ theo lô | Không làm chậm API; đổi lại có thể mất khoảng 2 giây log khi bị kill. Lô nào ghi xuống Oracle bị lỗi thì vào lại hàng đợi, đợt sau ghi tiếp; bị kill đúng lúc đó thì mất các dòng đang chờ | Bước 7.2 |
| Near Real-time chạy trong Oracle, không lên Airflow | Job mỗi phút; Airflow chỉ tắt / bật quanh lúc nạp lại | Bước 8 |

---

# 2. DETAIL DESIGN (theo workflow)

## Bước 1. Hạ tầng — `docker/`
- Mặc định chỉ chạy Oracle; các dịch vụ khác bật theo profile (bảng 1.3). Connector JSON không ghi cứng host, cổng, mật khẩu: tất cả là `${env:...}`, compose truyền từ `docker/.env`.
- Kafka ghi dữ liệu ở volume `kafka-data` (`KAFKA_LOG_DIRS`), nên tạo lại container không mất vị trí đọc (Bước 4). `docker compose down -v` xóa cả volume, khi đó phải chạy lại `c360_khoi_tao`.
- Mọi cổng chỉ mở trên `127.0.0.1`, vì Kafka, Kafka Connect và Kafka UI không có đăng nhập. Vào từ máy khác qua SSH tunnel (README).
- Container chết hoặc máy khởi động lại thì tự bật (`restart: unless-stopped`), trừ container đã `docker stop`. Lúc đó Docker không theo thứ tự `depends_on`: Oracle lên chậm hơn Connect, hoặc chết lúc Sink đang ghi, thì task của Sink `FAILED` và nằm luôn; Source thường tự thử lại, gặp 1 lần `FAILED` khi thử (chưa rõ nguyên nhân, bật lại thì chạy tiếp). Container Connect có vòng lặp mỗi phút xem cả hai connector, task hỏng thì bật lại, chạy tiếp từ vị trí đã lưu nên không mất, không trùng. Vòng lặp không đụng tới connector đang được DAG dừng. Lỗi không tự hết (ví dụ mất archive log) thì cứ mỗi phút lại hỏng một lần, xem log của container `connect`.
- Kafka chết rồi lên lại: Connect mặc định chờ 5 phút mới chạy tiếp connector, ở đây đặt 0 vì chỉ có 1 worker.

## Bước 2. Nguồn và dữ liệu giả lập — `sql/source/`, `generator/`
- **Script 1** (`seed.py`): sinh người sạch (`citizens.py`) rồi mới làm bẩn (`anomalies.py`) theo tỷ lệ ở `config.py`. Sinh và ghi từng khúc 100.000 người nên RAM không tăng theo số người (30/12). Mỗi dòng mang tag ca lỗi; `verify_seed.sql` đếm lại độc lập trên DB, phải khớp số Script 1 in ra.
- **Script 2** (`delta.py`): 9 kịch bản `INSERT` / `UPDATE` / `DELETE` + lô người mới, mốc thời gian lấy `SYSDATE` của DB, ghi kết quả C360 mong đợi ra `data/delta_<ts>.csv`.
- **Danh mục thật (từ 22/12):** 3 CSV helper gửi, không lên Git. Chỗ lệch Đề mục 2.4 thì theo dữ liệu thật: không có `STATUS` (ghi NULL); mã tỉnh 2 số, tỉnh / xã phân biệt bằng `IS_CAP_XA`; không có xã cũ tách sang từ 2 xã trở lên nên Script 1 thêm 2 ca mơ hồ (`00006`, `11956`); dân tộc Kinh 85% (giả định).

## Bước 3. Full Load Nguồn → Mirror — `sql/mirror/`, `jobs/full_load.py`
- Mirror: 4 bảng `MIR_VSS_*`. Bảng nhân khẩu chỉ lấy 23 / 111 cột mà C360 dùng (30/12), tên và kiểu giữ như nguồn để Full Load và Sink map theo tên; 3 danh mục lấy đủ cột. Kéo đủ 111 cột thì Full Load, CDC và đối soát phải xử lý thêm 88 cột không ai đọc. Đổi lại, sau này cần thêm cột thì phải thêm vào Mirror rồi nạp lại.
- **Phẳng, không partition** (Đề Phần 1 mục 2): mọi thao tác trên Mirror đi theo `MA_CD` (Sink, trigger, Near Real-time, đối soát), chia theo `MA_TINH` không giúp gì; `MA_TINH` lại bẩn (`34`, `034`, `00TTT`, rỗng), bảng nguồn cũng chỉ có partition `P_DEFAULT`.
- **Unique Index `(MA_CD, MA_HO_GD)` tạo sau khi nạp:** do `full_load.py` quản lý, không nằm trong DDL; trùng khóa của Sink.
- **Lấy thống kê bảng Mirror sau khi tạo index** (`DBMS_STATS`, thêm 28/12): Oracle chỉ tự lấy vào ban đêm. Chưa có thống kê thì Oracle dễ chọn sai cách đọc (quét cả bảng thay vì đi index).
- Các bước: SCN X = `max(SCN hiện tại, --min-scn S)` → tắt trigger Queue → xóa index, `TRUNCATE` → Spark đọc `AS OF SCN X`, chia theo `ORA_HASH(MA_CD, n-1) = i` (`--num-partitions` phần, `--threads` phần chạy cùng lúc), ghi thẳng, không `.cache()` / `.repartition()` → tạo lại index, bật trigger (cả khi lỗi) → so số dòng, lệch thì thoát mã 1. Cột `NUMBER` không precision đọc thành `DECIMAL(38,0)`.

## Bước 4. CDC Nguồn → Mirror — `sql/cdc/`, `jobs/cdc_connectors.py`
Redo log → Source (Debezium) → topic Kafka → Sink → Mirror. Chỉ bảng nhân khẩu; 3 danh mục nạp lại hằng ngày (Bước 8).

| Chuẩn bị Oracle | Vì sao |
|---|---|
| `01` Bật ARCHIVELOG | Redo xoay vòng bị ghi đè; có bản lưu thì Debezium dừng một lúc vẫn đọc bù được |
| `02` Redo 6 nhóm × 200 MB | Redo nhỏ đổi file liên tục, Debezium đọc chậm khi dữ liệu dồn dập. Từ 3 lên 6 nhóm (30/12): nhóm Debezium đang đọc ít bị ghi đè hơn (`ORA-01368`) |
| `03` User riêng cho Debezium | Tách khỏi tài khoản nguồn; chỉ có quyền đọc log, đọc bảng |
| `04` Supplemental log `ALL COLUMNS` | Nguồn không có khóa chính; redo thiếu cột thì không biết dòng nào bị sửa |

- **Khóa Sink `(MA_CD, MA_HO_GD)`:** một người ở nhiều hộ, khóa chỉ `MA_CD` thì hộ này ghi đè hộ kia. Đổi `MA_CD` là đổi khóa: Debezium gửi xóa khóa cũ + thêm khóa mới.
- **Mã hộ để trống** (sửa 31/12): Sink tìm dòng cũ bằng phép so sánh `=`, `NULL = NULL` không đúng nên dòng có `MA_HO_GD` trống bị thêm lần hai, vướng Unique Index và Sink dừng hẳn. Mirror ghi `-` thay cho trống: Source thay bằng `ThayGiaTriTrong.java` (build vào image Connect, `docker/connect/Dockerfile`), Full Load thay bằng `NVL`. View 04 đổi lại thành trống nên C360 và API không đổi.
- **Đổi chéo hoặc gộp mã trong cùng một hộ** (sửa 31/12): lệnh xóa của dòng sau xóa luôn dòng mà dòng trước vừa thêm, Mirror thiếu người. Đây là giới hạn của khóa `(MA_CD, MA_HO_GD)`. Đối soát báo lệch ở `NOI_DUNG`; chạy `EXEC DHUB.MIRROR_NAP_BU` để nạp lại đúng các mã đó từ nguồn, C360 tự cập nhật ở phút sau.
- **Bỏ qua thay đổi ngoài 23 cột** (sửa 31/12): `skip.messages.without.change = true`. Nguồn sửa một cột mà Mirror không giữ thì Debezium không gửi sự kiện, C360 không bị ghi lại vô ích.
- **Source → Full Load → Sink:** Source bật trước (`snapshot.mode = no_data`, đọc từ SCN S), Full Load chụp tại X ≥ S, Sink bật sau cùng. Thay đổi trước X có trong bản chụp, sau X có trong Kafka nên không mất; đoạn S → X có ở cả hai nhưng Sink ghi theo khóa nên không trùng. Giao dịch mở trước S, commit sau S: `internal.log.mining.transaction.snapshot.boundary.mode = all` để Source đọc lại từ đầu (sửa 24/12). DAG `c360_khoi_tao` chạy cả chuỗi (Bước 8).
- **Vị trí đọc phải thoát trạng thái snapshot** (sửa 29/12): nguồn chưa có thay đổi nào từ lúc tạo Source thì vị trí đọc còn `snapshot_completed = false`. Dừng rồi bật lại lúc này, Debezium chụp lại từ SCN hiện tại, bỏ qua mọi thay đổi trong lúc dừng mà vẫn báo `RUNNING`. `heartbeat.interval.ms = 10000` làm vị trí đọc thoát trạng thái đó dù nguồn không đổi; `wait_snapshot` chờ đến khi thoát hẳn mới cho Full Load chạy.
- **Dừng và chạy lại:** Connect dừng thì Mirror đứng yên, không báo lỗi. Vị trí đọc lưu trong Kafka, bật lại là đọc tiếp; gửi lặp vài tin nhắn cũng không sai vì ghi theo khóa. Mất thay đổi khi bản lưu redo bị xóa, tin nhắn quá 7 ngày chưa đọc, hoặc container Kafka bị xóa: chạy lại `c360_khoi_tao`. Vùng lưu archive log (FRA) giới hạn 80 GB (nâng từ 30 GB ngày 30/12 để chạy trên 8 triệu dòng), đầy thì nguồn không ghi được. Image Oracle không có RMAN nên archive log cộng dồn qua các lần chạy; chưa có dọn tự động (mỗi lượt dựng lại ở 7,9 triệu công dân sinh khoảng 10 GB).
- **Xóa archive log** (31/12): chỉ xóa file kết thúc trước SCN trong vị trí đọc của Source, bằng `SYS.DBMS_BACKUP_RESTORE.DELETEARCHIVEDLOG`. Xóa xong chạy `ALTER SYSTEM ARCHIVE LOG CURRENT` 6 lần (bằng số nhóm redo). Lúc đọc lại từ đầu, Debezium tìm từ đoạn redo cũ nhất còn trên Oracle và cần bản lưu của đoạn đó; thiếu bước này thì `source_doc_lai` hỏng.
- LAG của Sink về 0 chỉ nói Sink đuổi kịp Kafka; vẫn phải so Nguồn với Mirror (Bước 6).

## Bước 5. Chuẩn hóa C360 — `sql/c360/`

| File | Chức năng |
|---|---|
| `01_dm_views.sql` | View tỉnh / xã đang hiệu lực (tỉnh `IS_CAP_XA = 0`, xã `IS_CAP_XA = 1` có tỉnh cha đang hiệu lực) |
| `02_map_tables.sql` | 2 bảng Map mã gốc → mã hiện hành (`HIEN_HANH` / `SAP_NHAP` / `MO_HO`) |
| `03_refresh_map.sql` | `C360_REFRESH_MAP`: `DELETE` + `INSERT` trong 1 transaction; danh mục trống thì giữ Map cũ |
| `04_v_nhankhau_hop_le.sql` | Lọc nghiệp vụ + khử trùng: mỗi `MA_CD` 1 dòng mới nhất. `MODIFY_DATE` từ ngày mai trở đi coi như không có ngày sửa |
| `05_v_chuan_hoa.sql` | Chuẩn hóa từng cột, gắn `DQ_FLAGS` |
| `06_c360_table.sql` | Bảng `C360_THONG_TIN_CA_NHAN` (giá trị chuẩn + giá trị gốc) |
| `07_queue_control_log.sql` | Queue, bảng hồ sơ lỗi `C360_QUEUE_LOI`, Sync Control (cờ tạm dừng + khóa), Sync Log; `C360_DA_XOA` (người đã rời C360, cho API 4); `C360_TH_DAN_CU`, `C360_TH_DQ` (số đếm sẵn cho BI) |
| `08_trigger_mirror.sql` | Dòng Mirror đổi thì ghi `MA_CD` vào Queue; đổi `MA_CD` thì ghi cả mã cũ |
| `09_full_load.sql` | `C360_FULL_LOAD`: nạp lại toàn bộ bảng 06 từ view 05; `V_C360_TH_KHOA`, `C360_TONG_HOP_LAI`: tính lại 2 bảng tổng hợp |
| `10_near_real_time.sql` | `C360_NEAR_REAL_TIME` + job mỗi phút; `C360_XEP_LAI_LOI`; `C360_XEP_LAI_THEO_NGAY` |

Luồng: `Mirror → 04 (ai lên C360) → 05 (giá trị gì) → 09 / 10 ghi vào 06`; danh mục đi nhánh `01 → 03 → 02` để 05 tra cứu.

### View 05 – quy tắc chuẩn hóa

| Nhóm | Quy tắc | Cờ khi lỗi |
|---|---|---|
| Xã | Bù số 0 đầu đủ 5 số → tra Map xã | `XA_MO_HO` hoặc `XA_KHONG_MAP` |
| Tỉnh | Lấy theo xã; xã không ra tỉnh thì tra Map tỉnh từ mã khai báo (2 số). `00TTT` / `000` / `00` là có khai báo nhưng không xác định | `TINH_KHONG_MAP` |
| Tỉnh lệch xã | So tỉnh theo xã với tỉnh khai báo **sau khi map** (`34TTT` và xã Hưng Yên là khớp) | `TINH_LECH_XA` |
| Giá trị gốc | Giữ nguyên ở các cột `*_GOC` (3 nhóm địa chỉ, ngày sinh) | – |
| Họ tên | Cắt khoảng trắng thừa; `HO_TEN_KHONG_DAU` viết hoa | – |
| Ngày sinh | `YYYYMMDD` / `YYYYMM` / `YYYY`, đúng lịch, từ năm 1900 đến `SYSDATE` (giả định) | `NGAY_SINH_LOI` |
| Số định danh | Bỏ ký tự ngăn cách; `SO_CCCD` hợp lệ, không thì `SO_CMTND` hợp lệ. Hợp lệ = 12 số, 3 số đầu khác `000`, số thứ 4 từ 0 đến 3 (thế kỷ + giới tính), không phải 1 số lặp lại 12 lần | `KHONG_SO_DINH_DANH` |
| SĐT | Bỏ ký tự ngăn cách, `84` / `840` → `0`, bù số 0 thiếu; 10 số đầu 02–09 hoặc 11 số đầu 01–08 (`0000000000` là sai) | `SDT_LOI` |
| Quốc tịch | Đổi sang chữ hoa, join theo `MA` hoặc `ID` | `QUOC_TICH_KHONG_MAP` |
| Dân tộc | Join theo `ID` (1 `MA` có nhiều dòng sẽ nhân đôi người) | `DAN_TOC_KHONG_MAP` |

- Áp dụng cho cả 3 nhóm địa chỉ (thường trú, `_LH`, `_KS`); mỗi cờ ghi 1 lần, nối bằng `;`, tên cờ theo Đề Phần 3 mục 2. Không đẩy giá trị gốc sang cột chuẩn.
- **Cờ chỉ báo giá trị sai** (sửa 30/12): nguồn để trống thì cột chuẩn cũng NULL và không gắn cờ; riêng `KHONG_SO_DINH_DANH` vẫn gắn khi thiếu số định danh. Trên 48.817 người so với bản cũ: 29 cột giá trị giống hệt, `XA_KHONG_MAP` bớt 1.792, `NGAY_SINH_LOI` bớt 1.505, `TINH_KHONG_MAP` bớt 72, tất cả là ô nguồn để trống.
- View chỉ `LEFT JOIN` theo khóa, không gộp nhóm, để lọc được theo `MA_CD`. Procedure 10 `JOIN` lô Queue với view 05 kèm hint `LEADING` / `USE_NL` / `NO_MERGE` / `PUSH_PRED` để hỏi view theo từng `MA_CD` (đi index). Không có hint thì Oracle quét cả Mirror: bộ lọc nghiệp vụ dùng `NVL` / `UPPER` / `TRIM` nên nó đoán chỉ còn vài dòng, tưởng quét là rẻ. View 04 có thêm hint `DYNAMIC_SAMPLING` để Full Load và đối soát ước lượng đúng số dòng. Câu tìm người rời C360 cũng đi từ lô Queue rồi `NOT EXISTS` trên view 04; viết `C360 WHERE MA_CD IN (...)` thì mỗi lô quét cả bảng C360 (7,7 triệu người: 63–75 giây một lô, sau khi sửa 5–11 giây).

### Nạp C360 – Full Load và Near Real-time
- **Cắt lô (`v_cut`):** lấy `ID` lớn nhất trong Queue lúc bắt đầu; lấy và xóa Queue bằng một lệnh `DELETE ... RETURNING`, nên dòng `ID` nhỏ commit muộn vẫn nằm lại cho lần sau. Mỗi lô tối đa 5.000 dòng, 1 transaction, lỗi thì rollback. Mirror đọc sau khi lấy Queue nên luôn thấy thay đổi đã sinh ra dòng Queue đó.
- **Tách hồ sơ lỗi** (thêm 29/12, trước đó 1 hồ sơ lỗi chặn mọi hồ sơ phía sau): lô lỗi 2 lần đầu thì để phút sau thử lại, vì có thể chỉ là lỗi tạm thời. Lỗi lần thứ 3 liên tiếp thì chia đôi lô: nửa chạy được commit luôn, nửa lỗi chia tiếp đến khi còn 1 dòng, chuyển `MA_CD` đó sang `C360_QUEUE_LOI` rồi làm tiếp phần còn lại.
  - Quá 10 hồ sơ lỗi liền nhau, không có hồ sơ nào chạy được xen giữa, thì coi là lỗi chung (hết chỗ, view hỏng): rollback, giữ nguyên Queue, không tách.
  - Người bị tách giữ giá trị cũ trên C360, đối soát báo `LECH` ở `HO_SO_LOI` đến khi xử lý xong. Sửa nguyên nhân rồi chạy `EXEC DHUB.C360_XEP_LAI_LOI`; người đó có thay đổi mới và ghi được thì cũng tự ra khỏi bảng lỗi. `C360_FULL_LOAD` nạp lại tất cả nên xóa bảng này rồi ghi lại hồ sơ nào vẫn hỏng.
- **Full Load gặp hồ sơ hỏng** (thêm 30/12): `LOG ERRORS` bỏ qua hồ sơ đó, chuyển sang `C360_QUEUE_LOI`, những người còn lại vẫn nạp; Sync Log ghi số hồ sơ lỗi. Quá 1.000 hồ sơ thì coi là lỗi chung: dừng, báo lỗi.
- **Full Load và khóa** (sửa 24/12, lỗi chạy chồng Near Real-time làm thiếu người): `SELECT ... FOR UPDATE` Sync Control (chờ lô đang dở commit) → `TAM_DUNG = 1` → ghi người sắp rời C360 vào `C360_DA_XOA` → `TRUNCATE` → xóa Queue đang thấy → xóa C360 lần nữa (phòng 2 Full Load chồng nhau) → nạp từ view 05, `COMMIT` → tính lại bảng tổng hợp, gỡ cờ, `COMMIT`. Tách 2 lần `COMMIT` vì Oracle không cho đọc bảng vừa `INSERT APPEND` trong cùng transaction. Hỏng sau `TRUNCATE` thì giữ cờ = 1, sửa rồi chạy lại; hỏng trước `TRUNCATE` thì chỉ gỡ cờ nếu lúc đầu cờ = 0.
- **`TRUNCATE` không kích hoạt trigger:** nạp lại Mirror hoặc Map thì phải chạy `C360_FULL_LOAD` (DAG tự làm, Bước 8).
- **Quy tắc phụ thuộc hôm nay:** ngày sinh ở tương lai (view 05), `MODIFY_DATE` ở tương lai (view 04) và nhóm tuổi đổi khi sang ngày / năm mới, C360 không tự tính lại. `C360_XEP_LAI_THEO_NGAY` (DAG `c360_danh_muc` gọi mỗi ngày) xét từ `NGAY_TINH` trong Sync Control đến hôm nay, đưa các `MA_CD` này vào Queue; sang năm mới thì tính lại bảng tổng hợp. Lỡ vài ngày thì lần sau vẫn đủ.
- **Bảng tổng hợp cho BI** (thêm 30/12): `C360_TH_DAN_CU` (tỉnh × xã × nhóm tuổi × giới tính × tình trạng sống × loại giấy tờ), `C360_TH_DQ` (tỉnh × chuỗi cờ). Near Real-time trừ ô cũ, cộng ô mới của từng người trong **cùng transaction** với C360, nên không có job làm mới riêng và không lệch với C360. Nhóm tuổi tính theo năm của `NGAY_TINH`, không theo `SYSDATE`, để ô bị trừ đúng là ô đã cộng.
- **`C360_DA_XOA`:** người rời C360 (bị xóa, bị loại, đổi mã), qua Near Real-time hay Full Load; quay lại C360 thì ra khỏi bảng. Người rời Mirror đúng lúc C360 đang nạp lại thì Full Load tìm qua Queue ở bước cuối (sửa 31/12).

## Bước 6. Đối soát — `sql/recon/`
Đề Phần 3 mục 1. `DHUB.RECON_CHAY(p_so_mau)` (mặc định mẫu 1.000 người) ghi `RECON_RUN` (mỗi lần chạy: `DAT` / `LECH` / `LOI`) và `RECON_KET_QUA` (mỗi chỉ tiêu một dòng, `GHI_CHU` ghi mã lệch).

| Nhóm | Chỉ tiêu | So cái gì | Đạt khi |
|---|---|---|---|
| `NGUON_MIRROR` | `SO_DONG` | Số dòng nguồn và Mirror, tổng và theo từng `MA_TINH` gốc | Bằng nhau |
| `NGUON_MIRROR` | `DO_TRE_GIAY` | `MODIFY_DATE` mới nhất hai bên, số giây thay đổi cũ nhất chưa sang Mirror | Mirror không chậm hơn |
| `NGUON_MIRROR` | `NOI_DUNG` | Từng dòng, đủ 23 cột của Mirror; gộp 2 bảng rồi tìm dòng chỉ có ở 1 bên (thêm 29/12, đổi 30/12) | 0 dòng khác |
| `MIRROR_C360` | `SO_CONG_DAN` | `COUNT(DISTINCT MA_CD)` thỏa lọc trên Mirror và `COUNT(*)` C360 | Bằng nhau (Đề mục 5) |
| `MIRROR_C360` | `NHIEU_HO_MAU` | Mẫu người có từ 2 hộ: dòng hợp lệ mới nhất so với C360 (`ID`, `MA_HO_GD`, giá trị gốc) | Mẫu khớp hết |
| `MIRROR_C360` | `CON_SOT` | Người còn trên C360 nhưng không còn dòng hợp lệ trên Mirror | 0 người |
| `MIRROR_C360` | `NOI_DUNG` | Từng người, đủ 30 cột: view 05 tính từ Mirror so với C360 (thêm 29/12) | 0 người khác |
| `MIRROR_C360` | `HO_SO_LOI` | Số người trong `C360_QUEUE_LOI` (thêm 29/12) | 0 người |
| `MIRROR_C360` | `BANG_TONG_HOP` | Từng ô của 2 bảng tổng hợp so với đếm lại C360 (thêm 30/12) | 0 ô khác |
| `MIRROR_C360` | `DA_XOA` | Người vừa ở `C360_DA_XOA` vừa ở C360 (thêm 30/12) | 0 người |
| `CHAT_LUONG` | `SACH_HOAN_TOAN`, `CO_LOI` | Số dòng không cờ, số dòng từng cờ | Chỉ thống kê |

- **Đếm số dòng không đủ:** sửa CCCD không đổi số dòng, CDC dừng thì `SO_DONG` vẫn đạt, nên cần `DO_TRE_GIAY`. `SO_CONG_DAN` + `CON_SOT` cùng đạt thì tập người hai bên trùng nhau hoàn toàn.
- **Vì sao cần `NOI_DUNG`:** một thay đổi bị mất rồi thay đổi sau vẫn sang bình thường thì số dòng bằng nhau, độ trễ bằng 0, chỉ so nội dung mới thấy. Dùng để xác nhận dữ liệu sau khi đồng bộ dừng rồi chạy lại. So 1,08 triệu dòng nguồn và Mirror mất 22 giây (Codespaces 4 nhân).
- **Độc lập với C360:** `NHIEU_HO_MAU` viết lại bộ lọc và thứ tự chọn dòng theo Đề; mẫu lấy cả người có dòng bị loại (ca phải lùi về dòng cũ, ca phải vắng mặt). `NOI_DUNG` của `MIRROR_C360` dùng lại view 05 vì chỉ tìm người C360 chưa cập nhật, không kiểm quy tắc chuẩn hóa.
- **Thời điểm đọc:** mỗi chỉ tiêu là một câu `INSERT ... SELECT` nên hai bên cùng thời điểm; lệch khi CDC đang ghi thì chạy lại sau vài phút để phân biệt lệch thật với trễ (DAG tự thử lại, Bước 8).

## Bước 7. BI và API

### 7.1 Dashboard BI — `sql/bi/`, `docker/superset/`
Đề Phần 3 mục 2. View đọc 2 bảng tổng hợp ở Bước 5 (đổi 30/12, trước đó view đếm lại C360 mỗi lần truy vấn): dashboard có 34 truy vấn, ở vài triệu người mỗi truy vấn phải quét cả C360. Tên view và tên cột giữ nguyên nên dashboard không phải sửa.

| View | File | Nhóm | Mỗi dòng là |
|---|---|---|---|
| `V_BI_NHAN_KHAU` | 01 | 1. Nhân khẩu & định danh | Tỉnh × xã × nhóm tuổi × giới tính × tình trạng sống, `SO_NGUOI` |
| `V_BI_DINH_DANH` | 01 | 1 | Tỉnh × loại giấy tờ (`CO_DINH_DANH` / `CHI_CMND_9_SO` / `TRONG`), số người, tỷ lệ % trong tỉnh |
| `V_BI_DAN_CU` | 02 | 1 | Tỉnh × xã × nhóm tuổi × giới tính × tình trạng sống × loại giấy tờ: gộp 2 view trên để mọi biểu đồ tab 1 dùng chung 1 dataset và chung 3 ô lọc |
| `V_BI_DQ_CO` | 01 | 2. Chất lượng dữ liệu | Một cờ lỗi toàn quốc (thêm dòng `SACH_HOAN_TOAN`), số dòng, tỷ lệ % |
| `V_BI_DQ_TINH` | 01 | 2 | Một tỉnh, số dòng lỗi, tỷ lệ lỗi % |
| `V_BI_DQ_TINH_CO` | 02 | 2 | Tỉnh × cờ (9 cờ, `SACH_HOAN_TOAN`, `CO_IT_NHAT_1_LOI`), số người mang cờ, tổng số người của tỉnh |
| `V_BI_SYNC` | 01 | 3. Đồng bộ & đối soát | Một lô trong Sync Log: số khóa, `MERGE`, `DELETE`, thời gian, lỗi |
| `V_BI_QUEUE` | 02 | 3 | Đúng 1 dòng: số mã và số dòng đang chờ trong hàng đợi Near Real-time (không trả `MA_CD`) |
| `V_BI_RECON` | 02 | 3 | Một lần chạy `RECON_CHAY`: chỉ tiêu chính của 3 tầng, số kiểm tra lệch, tổng độ lệch (không trả `GHI_CHU` vì chứa `MA_CD`) |

- Không map được địa bàn thì xếp vào `(khong xac dinh)`, nên tổng dashboard luôn bằng số dòng C360. Tên tỉnh / xã lấy theo danh mục còn hiệu lực tại `SYSDATE` (`V_C360_DM_TINH_HL`, `V_C360_DM_XA_HL`), nên đơn vị vừa hết hiệu lực mà Map chưa làm mới cũng hiện "Chưa xác định". Nhóm tuổi tính từ 4 ký tự đầu `NGAY_SINH` (có thể chỉ có năm). Quy ước dữ liệu giả lập: `GIOI_TINH` `'1'` Nam / `'0'` Nữ, `IS_ALIVE` `'1'` còn sống / `'0'` đã mất, khác là `Khong ro`. Quy tắc nhóm tuổi, giới tính, tình trạng sống, loại giấy tờ chỉ viết ở `V_C360_TH_KHOA` (`09_full_load.sql`).
- **Tỷ lệ theo cờ ở `V_BI_DQ_TINH_CO`:** `TONG_DONG` lặp lại tổng số người của tỉnh ở mọi dòng. Metric chọn dòng bằng `CASE WHEN THU_TU = ...` (tử số lấy dòng của cờ, mẫu số lấy `TONG_DONG` của dòng `THU_TU = 0`), nên ra đúng tỷ lệ của bất kỳ nhóm tỉnh nào đang lọc. Cờ tỉnh / xã bật khi lỗi ở bất kỳ nhóm nào trong 3 nhóm địa chỉ, còn tỉnh của dòng là tỉnh thường trú, nên tỉnh có thật vẫn có người "có địa chỉ không xác định tỉnh" (25/12: 756 trong 1.131 người).
- **Danh sách 9 cờ** viết ở 8 nơi, thêm / bớt cờ phải sửa đủ: `05_v_chuan_hoa.sql` (nơi gắn cờ), `V_BI_DQ_CO`, `V_BI_DQ_TINH_CO`, `02_recon_procedure.sql`, nhãn `CO_LOI_HT` và `CO_LOI_TL` của dataset `v_bi_dq_co`, `CO_LOI_HT` của dataset `v_bi_dq_tinh_co`, 9 cột của chart ma trận lỗi `tq_233`.
- **Dashboard chính** `C360 - Nhân khẩu, định danh và chất lượng dữ liệu` (`dashboards/C360_tong_quan.yaml`, 24 biểu đồ `charts/tq_*.yaml`), 3 tab theo 3 nhóm của Đề Phần 3 mục 2, bố cục theo ảnh mẫu (25/12): đầu tab 4 thẻ số, rồi biểu đồ, rồi bảng; cuối tab có khối Markdown giải thích cách đọc (Superset 6.1 không hiện mô tả biểu đồ trên dashboard). Metric gộp bằng `SUM` vì view đã gộp sẵn; thẻ số của tab 3 dùng `MAX` (lô gần nhất, hàng đợi) hoặc `KEEP (DENSE_RANK LAST ORDER BY ID)` (lần đối soát gần nhất).
  - Tab 1 (`V_BI_DAN_CU`): thẻ tổng số công dân và 3 loại giấy tờ; số công dân theo loại giấy tờ của 12 tỉnh đông dân nhất (rộng hết hàng, xếp theo số công dân; thanh chồng 3 phần đã có số định danh / chỉ có CMND 9 số / trống hoặc sai định dạng, số cuối thanh là tổng); nhóm tuổi × giới tính (hàng riêng bên dưới); bảng tổng hợp theo tỉnh và theo xã (đủ mọi tỉnh, xã: số người, 3 loại giấy tờ và tỷ lệ, còn sống, đã mất).
  - Tab 2 (`V_BI_DQ_TINH_CO`, `V_BI_DQ_CO`): thẻ số công dân kiểm tra, sạch, có lỗi, tổng số lỗi; số công dân và tỷ lệ theo từng loại lỗi (toàn quốc); tỷ lệ có lỗi của 12 tỉnh cao nhất (không gồm nhóm "Chưa xác định" vì không phải một tỉnh: gồm người để trống địa chỉ và người có mã không tra được); ma trận lỗi theo tỉnh (đủ mọi tỉnh).
  - Tab 3 (`V_BI_SYNC`, `V_BI_QUEUE`, `V_BI_RECON`): thẻ hàng đợi, lô thành công gần nhất, số lô lỗi, số kiểm tra lệch của lần đối soát gần nhất; thời gian xử lý từng lô; MERGE / DELETE / số mã thay đổi mỗi phút; 2 tab con "Các lô gần nhất" và "Các lô bị lỗi"; lịch sử đối soát.
- **Dashboard cũ** `Báo cáo Hộ gia đình – Nhân khẩu (C360)` (`dashboards/HGD_C360_2.yaml`, 10 biểu đồ trên `V_BI_NHAN_KHAU`, `V_BI_DINH_DANH`, `V_BI_DQ_CO`, `V_BI_DQ_TINH`, `V_BI_SYNC`) vẫn còn trong export.
- **Tên hiển thị:** view giữ mã không dấu (`CO_DINH_DANH`, `XA_KHONG_MAP`, `NEAR_REAL_TIME`...). Dataset Superset thêm tên cột tiếng Việt (`verbose_name`) và cột tính toán `*_HT` (`CASE` đổi mã sang nhãn có dấu), nên đổi nhãn không phải sửa view. Giao diện không hiện mã cờ hay tên cột kỹ thuật; cờ chưa có nhãn hiện "Lỗi khác". Nhãn tỉnh bỏ chữ "Tỉnh" / "Thành phố" ở đầu (`TINH_HT`), `(khong xac dinh)` hiện là "Chưa xác định" (`TINH_HT`, `XA_HT`). Biểu đồ từng loại lỗi ghi tỷ lệ % cạnh tên lỗi (`CO_LOI_TL`), số ở cuối thanh là số công dân.
- **Màu:** mỗi nhãn một màu cố định (`label_colors` trong metadata dashboard, khóa theo tên đang hiện trên biểu đồ, không theo mã). Dashboard chính dùng tông dịu: xanh lá = tốt, vàng = cảnh báo, đỏ = nghiêm trọng, cam = lỗi; Nam / Nữ hai màu riêng. Bảng tổng hợp theo tỉnh và theo xã tô nền 3 cột tỷ lệ giấy tờ (xanh lá / vàng / đỏ, tỷ lệ càng cao càng đậm). Biểu đồ hỗn hợp theo phút đặt bảng màu riêng (`d3Category10`) vì không nhận `label_colors`. Metric viết dạng SQL (`SUM(SO_NGUOI)`), vì khi thử thì Superset 6.1 không áp `label_colors` cho metric dạng SIMPLE.
- **Ô lọc** của dashboard chính: *Tỉnh / Thành phố* (cột `TINH_HT`) áp cho tab 1 và tab 2, trừ biểu đồ từng loại lỗi (`V_BI_DQ_CO` không có cột tỉnh); áp được sang `V_BI_DQ_TINH_CO` vì 2 dataset cùng tên cột `TINH_HT`. *Loại giấy tờ*, *Tình trạng sống*: tab 1. *Khoảng thời gian* (cột `PHUT`): thẻ số lô lỗi, 2 biểu đồ và 2 bảng lô của tab 3. Dashboard cũ có 1 ô lọc tỉnh theo cột `TEN_TINH`.
- **Nhóm 3** chỉ tính lô Near Real-time và vẽ trên trục phân loại: biểu đồ thời gian xử lý mỗi điểm là 1 lô (`LO_HT` = giờ bắt đầu + số lô), biểu đồ biến động theo phút (`PHUT_HT`). Sync Log chỉ ghi khi lô có khóa, nên chỉ hiện các phút có lô. Thẻ "Lô Near Real-time gần nhất" chỉ lấy lô thành công (lô lỗi được hoàn tác nhưng vẫn ghi `KET_THUC`). Thẻ đối soát dùng `SO_KIEM_TRA_LECH` của lần chạy gần nhất, không dùng `DO_LECH`, vì `DO_LECH` không tính độ trễ Mirror (lần 8, 9, 10 có kết quả `LECH` mà `DO_LECH` = 0); lần gần nhất chạy lỗi thì thẻ trống. Bảng lô hiện tối đa 10.000 dòng. Dashboard cũ vẽ biến động theo phút trên trục thời gian thật (`PHUT`, resample 1 phút, `zerofill`).
- **1–2 phút** (Đề mục 5): tắt cache dữ liệu (`NullCache`), dashboard tự làm mới 60 giây. Độ trễ = CDC (khoảng 10 giây) + job C360 (tối đa 1 phút) + làm mới (tối đa 1 phút).
- Superset kết nối bằng `BI_RO` (chỉ `SELECT` 9 view `V_BI_*`). Dashboard export YAML ở `docker/superset/dashboard/`, được chép vào image lúc build; `start.sh` nạp một lần trên mỗi volume mới (file đánh dấu `.dashboard_imported`), đặt lại URI kết nối mỗi lần khởi động. Mật khẩu admin và `BI_RO` đọc từ biến môi trường bên trong Python, không nằm trên dòng lệnh; repo không chứa mật khẩu. Sửa export thì phải build lại image; trên volume đã có dashboard, `start.sh` không nạp lại, nên muốn cập nhật volume đang chạy phải import lại có ghi đè (overwrite). Volume đã có dashboard thì `import-dashboards` không ghi đè biểu đồ và dataset cũ: đổi nhãn trong YAML thì phải bỏ `superset.db` và `.dashboard_imported` để nạp lại từ đầu (31/12).

### 7.2 REST API — `api/`, `sql/api/`
Đề Phần 3 mục 3. Trả về theo tên của Đề: `MA_SO_BHXH` = `MA_CD`, `MA_SO_BHXH_CU` = `MA_CD_OLD`.

| API | Scope | Cách làm | Index |
|---|---|---|---|
| 1. `GET /api/v1/ca-nhan/{ma}` | `tra_cuu` | 1 câu `UNION ALL` dò `MA_CD` → `MA_CD_OLD` → `SO_DINH_DANH`, lấy tầng đầu có kết quả; không thấy 404, khớp từ 2 người 409 kèm ứng viên | PK, `IX_C360_MA_CD_OLD`, `IX_C360_SO_DINH_DANH` |
| 2. `POST /api/v1/ca-nhan/tra-cuu-lo` | `tra_cuu_lo` | Tối đa 1.000 mã (quá thì 422), mỗi mã trả như API 1; mã dài quá 50 ký tự báo 422 riêng mã đó, các mã khác vẫn có kết quả | Như API 1 |
| 3. `GET /api/v1/ca-nhan/tim-kiem` | `tim_kiem` | Bỏ dấu bằng đúng biểu thức của view 05; ngày sinh khớp phần đầu; tối đa 100 dòng | `IX_C360_TEN_NGAY_SINH` |
| 4. `GET /api/v1/ca-nhan/thay-doi` | `thay_doi` | Con trỏ `(SYNC_DATE, ID)` base64, chỉ trả dòng có `SYNC_DATE` cũ hơn 120 giây. `THAO_TAC` = `U` (mới / đổi, đủ trường) hoặc `D` (không còn trên C360, chỉ có mã, `ID`, `SYNC_DATE`) | `IX_C360_SYNC_DATE_ID`, `IX_C360_DA_XOA_SYNC_DATE_ID` |

- **Con trỏ cần cả `ID`:** Full Load ghi cùng một `SYNC_DATE` cho cả bảng. **Trễ 120 giây:** lô Near Real-time chưa commit thì chưa ai thấy; trả ngay thì con trỏ vượt qua và bỏ sót mãi mãi. Con trỏ kèm `MA_CD` cho trường hợp `ID` trống hoặc trùng (nguồn không ràng buộc). Điều kiện sau con trỏ tách thành 3 khoảng, mỗi khoảng đi thẳng tới chỗ cần đọc trong index, để trang cuối không chậm hơn trang đầu (sửa 30/12).
- **`IN (...)` làm tròn 1 / 10 / 100 / 1.000 tham số:** chỉ 4 câu SQL khác nhau, Oracle dùng lại execution plan.
- **Xác thực:** `X-API-Key` băm SHA-256 rồi tìm trong `API_KEY` (chỉ lưu mã băm); thiếu / sai 401, thiếu scope 403.
- **Audit Log:** middleware đưa vào hàng đợi trong bộ nhớ, luồng nền cứ 2 giây ghi một lô (tối đa 500 dòng); ghi cả lần bị từ chối. Oracle lỗi thì đưa lô đó lại hàng đợi, đợt sau ghi tiếp; mất kết nối đúng lúc `COMMIT` thì có thể ghi trùng. Hàng đợi tối đa 50.000 dòng, đầy thì bỏ dòng mới để không làm chậm API.
- **Trả 503 khi chưa phục vụ được:** C360 đang nạp lại hoặc lần nạp trước hỏng giữa chừng (`TAM_DUNG` = 1, bảng đang trống); Oracle treo hoặc mất kết nối. Chờ kết nối rảnh tối đa 5 giây, mỗi lần gọi Oracle tối đa 10 giây; Oracle treo hẳn thì driver chờ thêm một lần nữa để hủy câu lệnh, nên lâu nhất khoảng 20 giây.
- **Giới hạn request:** quá 512 KB thì trả 413 trước khi đọc hết body. Lúc này chưa kiểm key nên không có dòng Audit Log. Lô hợp lệ lớn nhất khoảng 285 KB.
- User Oracle riêng chỉ đọc C360, `C360_DA_XOA`, `C360_SYNC_CONTROL` và `API_KEY`, chỉ ghi Audit Log; container 256 MB, chạy bằng user `nobody`.

## Bước 8. Điều phối — `airflow/dags/` (xong 24/12)
Đề tuần 4: đưa các job lên Airflow DAG, cấu hình lịch chạy, tham số, retry.

- **Triển khai:** container `airflow standalone` (LocalExecutor, metadata SQLite), giao diện `127.0.0.1:8080`. Image Airflow 3.4.1 + JRE 17 để chạy Spark. Mount chỉ đọc `dags/`, `generator/`, `jobs/`, `docker/connect/`, `ojdbc11.jar`: DAG gọi lại đúng code đã viết. Kết nối truyền bằng biến môi trường, không mount `docker/.env`. `PARALLELISM = 4` (30/12): mặc định LocalExecutor mở sẵn 32 tiến trình, chiếm khoảng 1,65 GB lúc rảnh, Spark 8 luồng chạy thêm vào thì vượt 3 GB và bị dừng; còn 4 tiến trình thì lúc rảnh 959 MB. Giới hạn RAM 8 GB (31/12, trước là 3 GB): ở 7,9 triệu công dân, Airflow lúc rảnh 1,2 GB, Spark cao nhất 2,2 GB. `PYTHONUNBUFFERED = 1` để log Full Load hiện dần trên giao diện.
- Cả 3 DAG: `catchup = False`, `max_active_runs = 1`, giờ Việt Nam; task dùng chung ở `_c360.py`.

| DAG | Lịch | Tham số | Retry | Task |
|---|---|---|---|---|
| `c360_khoi_tao` | Chạy tay | `num_partitions` (8, 1–16), `threads` (2, 1–16) | 1 lần / 2 phút | `khong_chay_chong` → `tat_near_real_time` → `dung_connector` → `source_doc_lai` → `full_load` → `bat_sink` → `lam_moi_map` → `nap_c360` → `bat_near_real_time` → `luu_dau_van_tay`, `luong_binh_thuong` |
| `c360_danh_muc` | 00:30 hằng ngày | – | 1 lần / 2 phút | `da_khoi_tao` → `khong_chay_chong` → `luong_binh_thuong` → `tat_near_real_time` → `full_load_danh_muc` → `lam_moi_map` → `danh_muc_doi` → `nap_c360` → `bat_near_real_time` → `luu_dau_van_tay`, `xep_lai_theo_ngay` |
| `c360_doi_soat` | 01:00 hằng ngày, chạy tay trước / sau biến động | `so_mau` (1.000) | 1 lần / 5 phút | `da_khoi_tao` → `doi_soat` |

- **`c360_khoi_tao`:** `dung_connector` dừng Source rồi Sink, xong nạp lại cấu hình từ `docker/connect/*.json`, nên sửa file rồi chạy DAG là có hiệu lực. `source_doc_lai` dừng Source, đợi topic không dài thêm trong 10 giây rồi đưa Sink tới cuối topic (sự kiện cũ không đè lên Mirror sau Full Load), xóa vị trí đọc của Source, bật lại và trả SCN S qua XCom; `full_load` chạy `jobs.full_load --min-scn S`; `bat_sink` kiểm trigger Queue đang bật rồi mới bật Sink. Task cuối `luong_binh_thuong` kiểm lại toàn luồng: Source hỏng giữa chừng thì DAG báo lỗi.
- **`c360_danh_muc`:** `luong_binh_thuong` dừng ngay nếu Source, Sink (tính cả task bên trong), trigger Queue hoặc job Near Real-time chưa chạy, hoặc C360 đang nạp dở (`TAM_DUNG = 1`). `danh_muc_doi` so SHA-256 của Map + dân tộc + quốc tịch với lần nạp trước (Variable `c360_dau_van_tay_danh_muc`); không đổi thì bỏ qua `nap_c360`, vì nạp lại đổi `SYNC_DATE` cả bảng (API 4 trả cả bảng) và làm C360 trống lúc nạp. `bat_near_real_time` vẫn chạy (`none_failed`). Nạp danh mục hỏng giữa chừng mà job đã được bật tay thì lượt sau luôn nạp lại C360 (Variable `c360_danh_muc_nap_do`), vì có người đã được tính theo danh mục thiếu. Chạy 00:30 vì hiệu lực địa bàn và ngày sinh đổi theo ngày.
- **`c360_doi_soat`:** đợi khởi tạo / danh mục xong, gọi `RECON_CHAY`, lấy `RUN_ID` bằng `CURRVAL` (không dùng `MAX(ID)`); khác `DAT` thì task lỗi và thử lại sau 5 phút: lệch do trễ sẽ tự hết, lệch thật vẫn lỗi. Chạy 01:00 để kiểm kết quả của `c360_danh_muc`.
- **Môi trường mới:** Airflow chạy ngay lượt theo lịch gần nhất khi vừa thấy DAG, dù `catchup = False`. `da_khoi_tao` đọc `C360_SYNC_LOG`: chưa có lần `FULL_LOAD` nào `OK` thì bỏ qua mọi task sau (`skipped`, không báo lỗi). Đã nạp rồi thì luôn chạy, Mirror hay C360 trống vẫn báo lỗi. Connector vừa tạo chưa có trạng thái (Kafka Connect trả 404) thì `cdc_connectors.stop()` chờ tiếp, tối đa 180 giây.
- **Thiết kế chung:** ba DAG không chạy chồng nhau (sửa 31/12). Khởi tạo và danh mục cùng nạp Mirror, cùng tắt bật job; đối soát lúc C360 đang nạp lại thì báo `LECH` giả. Khởi tạo đợi danh mục, đối soát đợi cả hai (tối đa 90 phút); danh mục gặp khởi tạo thì bỏ qua lượt đó vì khởi tạo đã gồm việc của nó. Chỉ đợi một chiều nên không có hai DAG đợi lẫn nhau. Các bước dừng Source / Sink, Full Load, bật Sink kiểm điều kiện trước khi làm (Sink dừng, job tắt, trigger bật) nên retry an toàn. Chờ lô Near Real-time quá 300 giây thì bật lại job rồi mới báo lỗi. Mỗi task có giới hạn thời gian: 30 phút, riêng các bước nạp lớn và bước đợi 2 giờ, đối soát 4 giờ (tính cả lúc đợi). Kết nối Oracle có giới hạn riêng, ngắn hơn 1 phút (`call_timeout`): Airflow không ngắt được lệnh đang chờ Oracle. Script 1 / Script 2 là công cụ kiểm thử, chạy tay.
- **Vận hành:** Trigger trên giao diện hoặc `airflow dags trigger <dag>`; lỗi thì sửa rồi Clear từ task lỗi. Không dùng `airflow tasks test` / `dags test`: lệnh này tạo run tạm, scheduler chạy luôn các task phía trước (dừng connector, tắt Near Real-time).

---

# 3. KẾT QUẢ KIỂM CHỨNG

Chi tiết kiểm thử toàn trình: [Bao_cao_kiem_thu.md](Bao_cao_kiem_thu.md) (Batch 01, 50.000 công dân), [Bao_cao_kiem_thu_batch_02.md](Bao_cao_kiem_thu_batch_02.md) (Batch 02, 1 triệu công dân), [Bao_cao_kiem_thu_batch_03.md](Bao_cao_kiem_thu_batch_03.md) (Batch 03, 3 triệu công dân), [Bao_cao_kiem_thu_batch_04.md](Bao_cao_kiem_thu_batch_04.md) và [Bao_cao_kiem_thu_batch_05.md](Bao_cao_kiem_thu_batch_05.md) (Batch 04, 05, 7,9 triệu công dân).

| Hạng mục | Kịch bản | Kết quả |
|---|---|---|
| CDC | 50.000 người mới; tắt Connect rồi sửa 5 người | Nguồn = Mirror, lệch 0; bật lại sau khoảng 10 phút, cả 5 tự tới C360 |
| C360 | Tính lại view 05 bằng Python; thêm, sửa, đổi `MA_CD`, xóa, commit muộn, tạm dừng, lỗi giữa lô, Full Load chờ lô | Lệch 0 ô trên 30 cột; Full Load 97.649 dòng trong 5 giây; 50.000 khóa Near Real-time trong 4,2 giây; mọi ca đạt |
| Script 2 | 9 kịch bản × 100 người + 50.000 người mới | Đúng hết; C360 đủ dữ liệu khoảng 1 phút sau khi nguồn ghi xong |
| Nguồn | 100.000 người (seed 42), danh mục thật | `verify_seed.sql` khớp Script 1; dựng lại toàn luồng, đối soát đạt |
| Đối soát | Mẫu 10.000 người; ghi sai thẳng vào C360; tắt Connect rồi sửa CCCD 3 người | Đạt trong khoảng 1 giây; chỉ ra đúng mã bị sửa / thêm; chỉ `DO_TRE_GIAY` lệch, hết sau khoảng 2 phút |
| BI | 13 biểu đồ; đủ 4 loại biến động của Đề mục 5; dựng trên volume trống | Tổng nhóm 1 = số dòng C360; view đổi sau khoảng 65 giây (xấu nhất khoảng 2 phút); dashboard tự nạp |
| API | 401 / 403 / 404 / 409 / 422; execution plan; gọi API cho từng dòng manifest Script 2 | Đúng hết; cả 4 API đi index |
| Airflow | Chạy 3 DAG | Đạt; `source_doc_lai` một lần quá thời gian chờ, retry tự chạy lại thành công; danh mục không đổi thì bỏ qua `nap_c360` |
| Toàn trình (Batch 01) | Script 1 (50.000 công dân) → `c360_khoi_tao` → đối soát → Script 2 → đối soát → API, BI | 9/9 task trong 106 giây; đối soát lần 302, 303 đạt; Mirror = nguồn 103.663 dòng; C360 97.469 dòng, khớp manifest 50.900 dòng; API 17/17; BI = C360; không container nào bị kill |
| Toàn trình (Batch 02) | Như Batch 01, Script 1 sinh 1 triệu công dân | 9/9 task trong 393 giây (`full_load` 151 giây, `C360_FULL_LOAD` 147 giây); đối soát lần 342, 343 đạt; Mirror = nguồn 1.124.884 dòng; C360 1.024.800 dòng, khớp manifest 50.900 dòng; C360 xong 3 phút 25 giây sau khi Script 2 kết thúc (mỗi lô Near Real-time 16–75 giây); API 17/17; BI = C360; không container nào bị kill |
| Toàn trình (Batch 03) | Như Batch 02, Script 1 sinh 3 triệu công dân, chạy trên GitHub Codespaces | Đối soát đạt; Mirror = nguồn 3.275.099 dòng; C360 2.977.290 dòng, khớp manifest 50.900 dòng; API 17/17; BI = C360. Full Load cần Airflow 5 GB; Near Real-time đo lại sau khi có thống kê: mỗi lô 0,5–9 giây; dashboard tab 1, 2 quá 60 giây |
| Toàn trình (Batch 05) | Dựng lại 7,9 triệu công dân bằng code sau khi sửa 26 bug, Mirror 23 cột, chạy qua Airflow, rồi Script 2 | 11/11 task trong 32 phút 6 giây (`full_load` 475 giây, `nap_c360` 1.366 giây); đối soát lần 123, 141 đạt; Mirror = nguồn 8.591.907 dòng; C360 7.809.418 dòng, khớp manifest 50.900 dòng; BI = C360 |
| CDC dừng lâu (29/12, 50.000 công dân) | Dừng Source 40 phút, trong lúc đó nguồn đổi 8 đợt (10.226 dòng nguồn khác Mirror); thêm một lần kill Connect khi nguồn đang ghi | Trước khi sửa: mất toàn bộ thay đổi trong lúc dừng, connector vẫn `RUNNING`. Sau khi sửa: Mirror khớp nguồn từng dòng sau khoảng 31 giây, C360 sau 77 giây, 11.391 mã đúng manifest. Kill Connect: Mirror khớp sau 70 giây, 23.137 mã đúng manifest |
| Hồ sơ lỗi (29/12) | Giả lập 1 hồ sơ luôn lỗi đứng trước 6.000 hồ sơ; 4 hồ sơ lỗi xen trong 12.000; lỗi tạm thời; lỗi chung | Trước: 6.001 hồ sơ kẹt. Sau: đến lần lỗi thứ 3 tách đúng hồ sơ lỗi, còn lại cập nhật hết; lỗi tạm thời và lỗi chung không tách hồ sơ nào trong 3.000 hồ sơ chờ |
| Đối soát nội dung (29/12) | Sửa số điện thoại 1 dòng Mirror; sửa số điện thoại 1 người trên C360 | Bản cũ báo `DAT` khi Mirror sai; bản mới bắt được ca C360 và chỉ đúng mã. Lệch Nguồn - Mirror: bản mới đếm đúng số dòng khác khi Source đang dừng |
| API | Đo lại execution plan khi C360 lên 97.469 dòng | API 1, 3, 4 và API 2 đến 500 mã đi index; API 2 với 1.000 mã Oracle chọn quét full C360; chưa đo lại ở 1 triệu dòng |

---

# 4. QA

Những điểm Đề chưa nói rõ hoặc dữ liệu thật khác Đề, và cách đã chốt. Không còn câu hỏi bỏ ngỏ.

| # | Câu hỏi | Chốt | Ở đâu |
|---|---|---|---|
| 1 | Mirror có giữ partition như nguồn không, Unique Index `(MA_CD, MA_HO_GD)` tạo lúc nào (Đề Phần 1 mục 2 yêu cầu bàn và giải thích) | Bảng phẳng, không partition; index tạo sau khi nạp Full Load | Bước 3, mục 1.5 |
| 2 | Danh mục ĐBHC thật (CSV) khác Đề mục 2.4: không có `STATUS`, mã tỉnh 2 số, tỉnh / xã phân biệt bằng `IS_CAP_XA` | Theo dữ liệu thật (22/12): `STATUS` ghi NULL, tỉnh `IS_CAP_XA = 0`, xã `IS_CAP_XA = 1`; mã tỉnh chuẩn trên C360 vẫn 3 số như Đề (`'01'` → `'001'`) | Bước 2, Bước 5 |
| 3 | Danh mục thật không có xã cũ bị tách vào từ 2 xã mới trở lên, nên không có ca `XA_MO_HO` để thử | Script 1 thêm 2 ca mơ hồ dựa trên CSV (`00006`, `11956`) | Bước 2 |
| 4 | "Năm sinh ngoài khoảng hợp lý" chưa nêu khoảng | Từ năm 1900 đến `SYSDATE` (giả định) | View 05 |
| 5 | Mã tỉnh cũ đã sáp nhập (ví dụ `34` Thái Bình) đi với xã thuộc tỉnh mới (Hưng Yên) có tính là `TINH_LECH_XA` không | So tỉnh sau khi map, nên không lệch | View 05 |
| 6 | Một người có lỗi địa chỉ ở nhiều nhóm (thường trú, liên hệ, khai sinh) thì ghi cờ thế nào | Mỗi cờ ghi 1 lần; BI chia theo tỉnh thường trú | View 05, Bước 7.1 |
| 7 | Giá trị của `GIOI_TINH`, `IS_ALIVE` chưa quy định | Quy ước của dữ liệu giả lập: `'1'` Nam / `'0'` Nữ, `'1'` còn sống / `'0'` đã mất, khác là "Không rõ" | Bước 7.1 |
| 8 | "Phân bổ theo độ tuổi" chưa nêu cách chia nhóm | Tuổi = năm hiện tại − năm sinh; nhóm 10 năm, từ 80 tuổi gộp "80+", ngày sinh NULL là "Không rõ" | Bước 7.1 |
| 9 | Người không map được tỉnh / xã có tính vào thống kê theo địa bàn không | Có, xếp vào nhóm "Chưa xác định", nên tổng dashboard luôn bằng số dòng C360 | Bước 7.1 |
| 10 | BI dùng bảng tổng hợp (Data Mart) hay View (Đề cho chọn) | Cả hai: View đọc 2 bảng tổng hợp, cập nhật cùng transaction với C360 (đổi 30/12, trước đó View đếm thẳng C360) | Bước 7.1, mục 1.5 |
| 11 | Job Near Real-time mỗi phút (Đề tuần 2) có đưa lên Airflow không (Đề tuần 4: đưa các job lên DAG) | Giữ trong Oracle (`DBMS_SCHEDULER`); Airflow chỉ tắt / bật job quanh lúc nạp lại | Bước 8, mục 1.5 |
| 12 | Tỷ lệ dân tộc trong dữ liệu giả lập | Kinh 85% (giả định) | Bước 2 |
