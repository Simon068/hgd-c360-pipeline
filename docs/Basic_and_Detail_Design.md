# Basic & Detail Design — Pipeline HGD → C360 → BI & API

Cập nhật: 21/12.

---

# 1. BASIC DESIGN

## 1.1 Tổng quan
Dữ liệu Hộ gia đình – Nhân khẩu đi qua 4 tầng:

| Tầng | Vai trò |
|---|---|
| **Nguồn** (schema `VSS`) | DB nghiệp vụ, dữ liệu do Script 1 / Script 2 sinh ra |
| **Mirror** (`DHUB.MIR_VSS_*`) | Bản sao 100% nguồn, chưa xử lý gì. Khóa `(MA_CD, MA_HO_GD)` |
| **C360** (`DHUB.C360_*`) | Dữ liệu sạch, mỗi công dân 1 dòng. Khóa `MA_CD` |
| **Khai thác** | Đối soát 3 tầng, Dashboard BI, REST API |

## 1.2 Kiến trúc tổng thể

![Kiến trúc tổng thể pipeline HGD → C360](images/kien_truc_tong_the.svg)

Nét liền: đã làm. Nét đứt: chưa làm 

## 1.3 Công nghệ

| Thành phần | Công nghệ |
|---|---|
| DB nguồn và đích | Oracle 26ai Free (Docker), PDB `FREEPDB1` |
| Sinh dữ liệu | Python 3.11 |
| Full Load | PySpark 3.5 + JDBC |
| CDC | Debezium 3.7.1 + Kafka 3.7.1 |
| C360 | SQL / PL/SQL trong Oracle |
| BI, API | Chưa chốt công cụ |
| Điều phối | Airflow |
| Hạ tầng | Docker Compose |

## 1.4 Cấu trúc thư mục

```
docker/          hạ tầng: compose, cấu hình connector CDC, .env (bí mật, không lên Git)
generator/       Script 1 (seed.py) và Script 2 (delta.py)
jobs/            full_load.py (Nguồn → Mirror), cdc_connectors.py (tạo / xem connector)
sql/source/      tạo user, bảng nguồn, cấp quyền, kiểm chứng dữ liệu sinh ra
sql/cdc/         chuẩn bị Oracle cho CDC
sql/mirror/      bảng Mirror
sql/c360/        chuẩn hóa C360
sql/recon/       đối soát   (chưa làm)
api/             REST API   (chưa làm)
airflow/dags/    DAG lập lịch   (chưa làm)
docs/            thiết kế, task, QA
```

---

# 2. DETAIL DESIGN (theo workflow)

## Bước 1. Hạ tầng — `docker/`
- `docker-compose.yml`: Oracle (giờ Việt Nam, RAM 4 GB); profile `cdc` thêm Kafka, Kafka Connect, Kafka UI.
- `connect/vss-source.json`, `connect/mirror-sink.json`: cấu hình 2 connector, mọi thông tin kết nối là `${env:...}` lấy từ `.env`.

## Bước 2. Nguồn và dữ liệu giả lập — `sql/source/`, `generator/`

| File | Chức năng |
|---|---|
| `sql/source/00–02` | Tạo user `VSS`, `DHUB`; 4 bảng nguồn; cấp quyền đọc cho `DHUB` |
| `generator/seed.py` | **Script 1**: xóa 4 bảng nguồn rồi sinh lại danh mục + nhân khẩu, có cài dữ liệu bẩn |
| `generator/config.py` | Tỷ lệ từng loại dữ liệu bẩn |
| `generator/catalogs.py`, `citizens.py`, `anomalies.py` | Sinh danh mục → sinh người sạch → làm bẩn |
| `generator/delta.py` | **Script 2**: đẩy biến động `INSERT` / `UPDATE` / `DELETE`, ghi kết quả mong đợi ra `data/delta_*.csv` |
| `sql/source/verify_seed.sql` | Đếm lại từng loại dữ liệu bẩn trong DB để đối chiếu với số Script 1 in ra |

## Bước 3. Full Load Nguồn → Mirror — `sql/mirror/`, `jobs/full_load.py`
- `01_mirror_tables.sql`: 4 bảng `MIR_VSS_*`, cột giống nguồn.
- `full_load.py`: lấy SCN → xóa index, `TRUNCATE` Mirror → Spark đọc song song `AS OF SCN` (chia theo `ORA_HASH(MA_CD)`) → ghi Mirror → tạo lại Unique Index `(MA_CD, MA_HO_GD)` → so số dòng.

## Bước 4. CDC Nguồn → Mirror — `sql/cdc/`, `jobs/cdc_connectors.py`
Luồng: Oracle ghi redo log → **Source** (Debezium) đọc redo log → topic Kafka → **Sink** ghi vào Mirror. Chỉ áp dụng cho bảng nhân khẩu; 3 bảng danh mục nạp bằng Full Load (QA #2, chờ mentor).

### Chuẩn bị Oracle

| Script | Làm gì | Vì sao |
|---|---|---|
| `01` | Bật ARCHIVELOG | Redo log bị ghi đè xoay vòng. Có bản lưu thì Debezium dừng một thời gian vẫn đọc bù được |
| `02` | Redo log 3 nhóm × 200 MB (mặc định 2 × 10 MB) | Redo nhỏ phải đổi file liên tục, Debezium đọc chậm khi dữ liệu dồn dập |
| `03` | Tạo user riêng cho Debezium | Tách khỏi tài khoản nguồn; có quyền đọc log, đọc bảng và tạo bảng tạm của Debezium |
| `04` | Ghi đủ mọi cột vào redo (`ALL COLUMNS`) | Bảng nguồn không có khóa chính. Nếu redo chỉ có cột bị sửa thì không biết đó là dòng nào |

### Mỗi thay đổi là một tin nhắn
Tin nhắn gồm loại thay đổi `op` (`c` thêm, `u` sửa, `d` xóa), giá trị trước (`before`), giá trị sau (`after`) và SCN, tức vị trí trong nhật ký Oracle.

### Khóa của Sink: `(MA_CD, MA_HO_GD)`
Một công dân có thể ở nhiều hộ. Nếu khóa chỉ là `MA_CD` thì thay đổi ở hộ này ghi đè mất dòng của hộ kia. Khóa này trùng với Unique Index trên Mirror. Khi đổi `MA_CD`, tức là đổi khóa, Debezium gửi thành xóa khóa cũ và thêm khóa mới, nên Mirror không còn dòng mang mã cũ.

### Nối Full Load với CDC: Source → Full Load → Sink
1. Tạo **Source** trước: bắt đầu ghi nhận thay đổi vào Kafka từ thời điểm S.
2. Chạy **Full Load**: chụp nguồn tại thời điểm X, sau S.
3. Tạo **Sink** cuối cùng: áp dụng mọi thay đổi từ S trở đi vào Mirror.

- **Không mất:** thay đổi trước X nằm trong bản chụp, thay đổi sau X nằm trong Kafka.
- **Không trùng:** thay đổi từ S đến X có ở cả hai nơi, nhưng Sink dùng `upsert` / `delete` theo khóa nên ghi lại lần nữa vẫn ra cùng kết quả.
- **Điều kiện:** tạo Source lúc nguồn không có giao dịch dở dang. Giao dịch mở trước S mà commit sau X có thể bị bỏ sót (chưa thử ca này).
- Không chạy Full Load khi Sink đang ghi. Nạp lại từ đầu thì làm lại đủ 3 bước, sau đó chạy `C360_FULL_LOAD`.

### Khi dừng và chạy lại
Source lưu vị trí đã đọc trong Oracle, Sink lưu vị trí đã đọc trong Kafka. Cả hai nằm trong Kafka, nên bật lại là đọc tiếp. Có thể gửi lặp vài tin nhắn cuối, nhưng ghi theo khóa nên không sai kết quả.

| Tình huống | Hậu quả | Xử lý |
|---|---|---|
| Connect dừng | Mirror đứng yên, không báo lỗi | `docker start connect` |
| Bản lưu redo cần đọc đã bị xóa, hoặc tin nhắn quá 7 ngày chưa được Sink đọc | Mất thay đổi | Làm lại Source → Full Load → Sink |
| Container Kafka bị xóa (`docker compose down`) | Mất vị trí đọc vì chưa gắn volume | Như trên. Chỉ dùng `docker stop` / `docker start` |
| Vùng lưu redo đầy (giới hạn 10 GB) | Nguồn không ghi được nữa | Dọn bản lưu Debezium đã đọc xong. Hiện chưa có dọn tự động |

### Khi hàng trăm nghìn thay đổi dồn về
- **Kafka là vùng đệm:** nguồn không phải chờ Mirror. Bị trễ nghĩa là dữ liệu tới muộn, không phải mất.
- **Đã làm:** tăng redo log; trigger trên Mirror chỉ ghi khóa vào Queue để không làm chậm Sink; Script 2 chia lô bằng `--batch` và `--sleep`.
- **Theo dõi:** xem LAG của nhóm `connect-mirror-sink` trong Kafka, về 0 là Sink đã đuổi kịp Kafka. LAG = 0 chưa nói lên Source đã đọc kịp Oracle, nên vẫn phải so Nguồn với Mirror.
- **Nếu vẫn chậm:** tăng số dòng mỗi lô của Sink, sau đó mới tăng số partition và số task. Chưa áp dụng vì mức tải đã thử chưa cần.

### Kiểm chứng 21/12
- 50.000 người mới (lô 1.000, nghỉ 2 giây): Nguồn = Mirror = 157.391 dòng, nội dung lệch 0 dòng. Chưa thử đẩy liên tục không nghỉ.
- Tắt Connect rồi sửa 5 người ở nguồn: số dòng hai bên vẫn bằng nhau, chỉ lộ ra khi so `MAX(MODIFY_DATE)`. Bật lại sau khoảng 10 phút, cả 5 người tự tới C360 mà không phải chạy lại gì.

## Bước 5. Chuẩn hóa C360 — `sql/c360/`

| File | Chức năng | Trạng thái |
|---|---|---|
| `01_dm_views.sql` | View danh mục tỉnh / xã đang hiệu lực | Xong |
| `02_map_tables.sql` | 2 bảng Map: mã tỉnh / xã gốc → mã hiện hành (`HIEN_HANH` / `SAP_NHAP` / `MO_HO`) | Xong |
| `03_refresh_map.sql` | Procedure làm mới Map (`DELETE` + `INSERT` trong 1 transaction) | Xong |
| `04_v_nhankhau_hop_le.sql` | View lọc nghiệp vụ + khử trùng: mỗi `MA_CD` 1 dòng mới nhất | Xong |
| `05` view chuẩn hóa | Làm sạch tỉnh / xã, ngày sinh, SĐT, CCCD, họ tên, dân tộc, quốc tịch; gắn `DQ_FLAGS` | Xong 21/12 |
| `06_c360_table.sql` | Bảng đích `C360_THONG_TIN_CA_NHAN` (giá trị chuẩn + giá trị gốc) | Xong |
| `07` Queue, Sync Control, Sync Log | Hàng đợi `MA_CD` cần tính lại; cờ tạm dừng + khóa; nhật ký mỗi lần chạy | Xong 21/12 |
| `08` trigger trên Mirror | Mỗi dòng Mirror đổi thì ghi `MA_CD` vào Queue; đổi `MA_CD` thì ghi cả mã cũ | Xong 21/12 |
| `09` `C360_FULL_LOAD` | Nạp lại toàn bộ bảng 06 từ view 05 | Xong 21/12 |
| `10` `C360_NEAR_REAL_TIME` | Job mỗi phút: lấy từng lô trong Queue, `MERGE` người còn hợp lệ, `DELETE` người không còn | Xong 21/12 |

Luồng: `Mirror → 04 (ai lên C360) → 05 (giá trị gì) → 09 / 10 ghi vào 06`. Danh mục đi nhánh riêng `01 → 03 → 02` để 05 tra cứu.

### View 05 – thiết kế chuẩn hóa (`05_v_chuan_hoa.sql`, xong 21/12)
Đầu vào: view 04. Đầu ra: mỗi `MA_CD` 1 dòng, đủ các cột của bảng 06 trừ `SYNC_DATE` (do 09 / 10 ghi). Cả 09 và 10 chỉ đọc view này (Đề Phần 2 mục 5).

| Nhóm | Quy tắc | Cờ khi không ra giá trị chuẩn | Đề |
|---|---|---|---|
| Xã | Bù số 0 đầu cho đủ 5 số → tra Map xã | `XA_MO_HO` nếu Map ghi `MO_HO`, còn lại `XA_KHONG_MAP` | Phần 1 mục 1, Phần 2 mục 2 |
| Tỉnh | Lấy tỉnh theo xã; xã không ra tỉnh thì tra Map tỉnh từ mã khai báo (đưa về 2 số) | `TINH_KHONG_MAP` | Phần 1 mục 1, Phần 2 mục 2 |
| Tỉnh lệch xã | So tỉnh theo xã với tỉnh khai báo **sau khi đã map** (`34TTT` và xã Hưng Yên là khớp) | `TINH_LECH_XA` | Phần 1 mục 1, Phần 2 mục 2 |
| Giá trị gốc | Giữ nguyên giá trị nguồn ở các cột `*_GOC` (3 nhóm địa chỉ, ngày sinh) | – | Phần 2 mục 2, Phần 2 mục 3 |
| Họ tên | Cắt khoảng trắng thừa; không dấu viết hoa tính từ `HO_TEN` | – | Phần 2 mục 3 |
| Ngày sinh | `YYYYMMDD` / `YYYYMM` / `YYYY`, đúng lịch, năm 1900–2026 (QA #1) | `NGAY_SINH_LOI` | Phần 2 mục 3 |
| Số định danh | `SO_CCCD` đủ 12 số, không thì `SO_CMTND` đủ 12 số | `KHONG_SO_DINH_DANH` | Phần 2 mục 3 |
| SĐT | Bỏ khoảng trắng → đổi đầu `84` / `840` thành `0`, bù số 0 thiếu → 10–11 số | `SDT_LOI` | Phần 1 mục 1, Phần 2 mục 3 |
| Quốc tịch | Join theo `MA` hoặc theo `ID` | `QUOC_TICH_KHONG_MAP` | mục 2.3, Phần 2 mục 3 |
| Dân tộc | Join theo `ID`, không join theo `MA` (1 `MA` nhiều dòng sẽ nhân đôi người) | `DAN_TOC_KHONG_MAP` | mục 2.2, Phần 2 mục 3 |

- Địa chỉ áp dụng cho cả 3 nhóm: thường trú, `_LH`, `_KS`. Tên cờ dùng đúng tên trong Đề Phần 3 mục 2; nhóm nào lỗi cũng gắn cùng một cờ, mỗi cờ ghi 1 lần, nối bằng `;`.
- Tỉnh khai báo là mã không tồn tại (`99TTT`) mà xã ra tỉnh khác: vẫn là `TINH_LECH_XA`. Tỉnh để trống thì không gắn cờ lệch.
- Cờ quốc tịch / dân tộc không map được là yêu cầu của Đề Phần 2 mục 4; tên cờ theo cùng mẫu `*_KHONG_MAP` của Đề Phần 3 mục 2. Giá trị nguồn NULL cũng gắn cờ: **cột chuẩn NULL thì phải có cờ**, nhờ vậy kiểm tra được bằng 1 câu SQL.
- Không tra được thì để NULL, không đẩy giá trị gốc sang cột chuẩn (`'233'` dài hơn cột 2 ký tự sẽ làm hỏng cả lô ghi).
- View chỉ dùng `LEFT JOIN` theo khóa, không gộp nhóm, để Near Real-time lọc được theo `MA_CD`.
- Lưu ý cho procedure 10: `WHERE MA_CD IN (SELECT ... FROM Queue)` làm Oracle quét cả bảng Mirror; viết `FROM Queue CROSS APPLY (view 05 theo từng MA_CD)` thì đi index (đã xem execution plan 21/12).

Kết quả kiểm chứng 21/12: 292.375 dòng = 292.375 `MA_CD` = view 04; tính lại độc lập bằng Python, lệch 0 ô trên 30 cột; đọc cả view khoảng 9 giây. Sau đó dựng lại dữ liệu với 100.000 người (seed 42): Nguồn = Mirror = 107.491 dòng, nội dung lệch 0 dòng; view 05 ra 97.649 dòng = số `MA_CD` hợp lệ.

### Nạp C360 – Full Load và Near Real-time (`07`–`10`)
- **Lô:** `v_cut` = `ID` lớn nhất trong Queue lúc bắt đầu. Lấy và xóa Queue bằng cùng một lệnh `DELETE ... RETURNING`, nên chỉ dòng đã nhìn thấy mới bị xóa; dòng `ID` nhỏ nhưng commit muộn vẫn nằm lại cho lần sau. Mỗi lô tối đa 5.000 dòng Queue, là 1 transaction; lỗi thì rollback, Queue còn nguyên.
- **Đọc sau khi lấy Queue:** Mirror được đọc sau bước lấy Queue, nên luôn thấy thay đổi đã sinh ra dòng Queue đó.
- **Khóa:** cả hai procedure khóa dòng Sync Control. Full Load đặt `TAM_DUNG = 1` (phải chờ lô đang dở commit) → `TRUNCATE` → xóa các dòng Queue đang thấy → nạp từ view 05 → gỡ cờ. Thay đổi đến sau bước xóa Queue được giữ lại cho phút sau.
- **Full Load hỏng sau khi `TRUNCATE`:** giữ cờ tạm dừng, sửa lỗi rồi chạy lại `C360_FULL_LOAD`.
- **`TRUNCATE` không kích hoạt trigger:** nạp lại Mirror (`jobs.full_load`) hoặc làm mới Map thì phải chạy `C360_FULL_LOAD` sau đó.
- **Map rỗng:** `C360_REFRESH_MAP` báo lỗi và giữ Map cũ nếu danh mục trên Mirror đang trống.

Kiểm chứng 21/12 (100.000 người): Full Load 97.649 dòng trong 5 giây; 50.000 khóa Near Real-time trong 4,2 giây; C360 so với view 05 lệch 0 dòng. Thử bằng dòng giả ghi thẳng vào Mirror: thêm, sửa, đổi `MA_CD`, xóa, bị loại / duyệt lại, commit muộn, tạm dừng, lỗi giữa lô, Full Load chờ lô – đều đạt.

Chạy trọn luồng bằng Script 2 (21/12): 900 người của 9 kịch bản sửa / xóa / đổi mã và 50.000 người mới đều đúng kết quả mong đợi trên C360. Đợt 50.000 người (lô 1.000, nghỉ 2 giây) ghi vào nguồn trong 102 giây; C360 đủ dữ liệu khoảng 1 phút sau khi nguồn ghi xong; topic Kafka tăng khoảng 1,1 GB.

## Bước 6. Đối soát — `sql/recon/` (chưa làm)
So số dòng Nguồn ↔ Mirror (tổng và theo tỉnh); số công dân hợp lệ Mirror ↔ số dòng C360; thống kê `DQ_FLAGS`.

## Bước 7. BI và API — `api/` (chưa làm)
- BI 3 nhóm: nhân khẩu theo địa bàn, chất lượng dữ liệu, giám sát đồng bộ.
- API 4 endpoint đọc C360, xác thực `X-API-Key`, ghi Audit Log.

## Bước 8. Điều phối — `airflow/dags/` (chưa làm)
Đưa các job lên DAG: lịch chạy, tham số, retry.
