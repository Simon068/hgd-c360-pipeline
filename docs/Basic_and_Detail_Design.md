# Basic & Detail Design — Pipeline HGD → C360 → BI & API

Cập nhật: 23/12.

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

Nét liền: đã làm. Nét đứt: chưa làm (đến 23/12 chỉ còn Airflow, tuần 4).

## 1.3 Công nghệ

| Thành phần | Công nghệ |
|---|---|
| DB nguồn và đích | Oracle 26ai Free (Docker), PDB `FREEPDB1` |
| Sinh dữ liệu | Python 3.11 |
| Full Load | PySpark 3.5 + JDBC |
| CDC | Debezium 3.7.1 + Kafka 3.7.1 |
| C360 | SQL / PL/SQL trong Oracle |
| BI | Apache Superset (Docker, profile `bi`) đọc view trong Oracle |
| API | FastAPI + uvicorn, driver `oracledb` (Docker, profile `api`) |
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
sql/recon/       đối soát
sql/bi/          view phục vụ Dashboard BI
docker/superset/ image và cấu hình Superset, file export dashboard
sql/api/         user, index trên C360, bảng API key và Audit Log cho REST API
api/             REST API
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
| `generator/catalogs.py`, `citizens.py`, `anomalies.py` | Đọc danh mục thật từ CSV → sinh người sạch → làm bẩn |
| `generator/delta.py` | **Script 2**: đẩy biến động `INSERT` / `UPDATE` / `DELETE`, ghi kết quả mong đợi ra `data/delta_*.csv` |
| `sql/source/verify_seed.sql` | Đếm lại từng loại dữ liệu bẩn trong DB để đối chiếu với số Script 1 in ra |

### Danh mục thật (từ 22/12)
Ba danh mục lấy từ CSV helper gửi (`DM_DBHC_*.csv`, `DM_DAN_TOC_*.csv`, `DM_QUOC_TICH_*.csv`), đặt ở thư mục `config.DANH_MUC_DIR`, không đưa lên Git. Danh mục địa bàn thật lệch mô tả của Đề mục 2.4, làm theo dữ liệu thật (QA #3):
- Không có cột `STATUS`: ghi NULL. Cột `DM_VUNG_ID` không có trong bảng nguồn: bỏ.
- Mã tỉnh 2 số (`01`); `MA_CHA` của tỉnh là `0003` (dòng Trung ương đã hết hiệu lực). Tỉnh nhận diện bằng `IS_CAP_XA = 0`, xã bằng `IS_CAP_XA = 1`.
- Bảng nhân khẩu vẫn ghi mã tỉnh dạng `NNTTT` như Đề (`34TTT`), lấy từ 2 số của mã tỉnh trong danh mục.
- Danh mục thật không có mã xã cũ nào bị tách sang từ 2 xã mới trở lên. Script 1 thêm 2 ca xã mơ hồ bằng cách chép một mã xã cũ thật sang `MA_DBHC_SN` của một xã khác (`MO_HO_THEM`, QA #4): `00006` (cùng tỉnh Hà Nội) và `11956` (Hưng Yên sang TP.HCM). Nếu CSV đổi làm cặp mã không còn hợp lệ thì Script 1 báo lỗi.
- Dân tộc Kinh chiếm 85% (`DAN_TOC_KINH_RATE`, giả định), các dân tộc còn lại chia đều.

Kiểm chứng 22/12 (100.000 người, seed 42): nguồn 107.555 dòng; `verify_seed.sql` khớp số với Script 1 ở cả 3 nhóm địa chỉ; đủ các giá trị ví dụ của Đề. Dựng lại toàn luồng (Source → Full Load → Sink): Full Load khớp 4 bảng; Map tỉnh 36 hiện hành / 29 sáp nhập, Map xã 3.322 hiện hành / 6.717 sáp nhập / 2 mơ hồ; C360 97.657 dòng = view 04; đối soát đạt (206 chỉ tiêu đạt, 0 lệch).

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
- Làm lại mà không xóa connector (đã dùng 22/12): dừng cả hai connector, xóa vị trí đã đọc của Source qua REST API của Connect, bật lại Source để có S mới, chạy Full Load, rồi bật lại Sink. Lần 22/12: S = 3.550.918, X = 3.553.823.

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
| `01_dm_views.sql` | View danh mục tỉnh / xã đang hiệu lực (tỉnh `IS_CAP_XA = 0`, xã `IS_CAP_XA = 1` có tỉnh cha đang hiệu lực; không dùng `STATUS`, QA #3) | Xong |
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

## Bước 6. Đối soát — `sql/recon/`
Đề Phần 3 mục 1. Hai file: `01_recon_tables.sql` tạo bảng kết quả, `02_recon_procedure.sql` tạo procedure `DHUB.RECON_CHAY(p_so_mau)`. Chạy bằng `EXEC DHUB.RECON_CHAY` (mặc định lấy mẫu 1.000 người).

### Bảng kết quả
- `RECON_RUN`: mỗi lần chạy là một dòng, gồm thời điểm bắt đầu, thời điểm kết thúc và kết quả `DAT` / `LECH` / `LOI`. Khi lỗi, cột `LOI` giữ thông báo của Oracle.
- `RECON_KET_QUA`: mỗi chỉ tiêu là một dòng, gồm `NHOM`, `CHI_TIEU`, `PHAM_VI` (`TONG`, mã tỉnh, `MAU` hoặc tên cờ), `GIA_TRI_1` (bên trái), `GIA_TRI_2` (bên phải), `KET_QUA` (`DAT` / `LECH` / `THONG_KE`) và `GHI_CHU` (ví dụ mã công dân bị lệch).
- Xem lần chạy mới nhất: `SELECT * FROM DHUB.RECON_KET_QUA WHERE RUN_ID = (SELECT MAX(ID) FROM DHUB.RECON_RUN)`.

### Các kiểm tra
| Nhóm | Chỉ tiêu | So cái gì | Đạt khi |
|---|---|---|---|
| `NGUON_MIRROR` | `SO_DONG` | Số dòng bảng nhân khẩu ở nguồn và Mirror, tính tổng và theo từng `MA_TINH` gốc. Mã rỗng được tính là `(trong)` | Hai số bằng nhau |
| `NGUON_MIRROR` | `DO_TRE_GIAY` | `MODIFY_DATE` mới nhất ở hai bên. Nếu Mirror chậm hơn thì ghi số giây mà thay đổi cũ nhất chưa sang Mirror đã phải chờ | Mirror không chậm hơn nguồn |
| `MIRROR_C360` | `SO_CONG_DAN` | Số `MA_CD` khác nhau còn hợp lệ trên Mirror (lọc `TYPEID`, `TRANG_THAI_DUYET` theo Đề Phần 2 mục 2) và số dòng C360 | Hai số bằng nhau (yêu cầu nghiệm thu của Đề) |
| `MIRROR_C360` | `NHIEU_HO_MAU` | Mẫu ngẫu nhiên `p_so_mau` người có từ 2 hộ trở lên. Tính lại dòng hợp lệ mới nhất rồi so với C360 các cột `ID`, `MA_HO_GD`, giá trị gốc của tỉnh, xã, ngày sinh, CMTND và CCCD | Mọi người trong mẫu đều khớp |
| `MIRROR_C360` | `CON_SOT` | Người còn trên C360 nhưng không còn dòng hợp lệ nào trên Mirror (đã bị xóa hoặc bị loại) | 0 người |
| `CHAT_LUONG` | `SACH_HOAN_TOAN`, `CO_LOI` | Số dòng C360 không có cờ nào, và số dòng mang từng cờ trong 9 cờ `DQ_FLAGS` (Đề Phần 3 mục 2) | Chỉ thống kê |

### Thiết kế
- **Đếm số dòng không đủ.** Sửa CCCD không làm đổi số dòng, nên CDC có dừng thì `SO_DONG` vẫn đạt. Vì vậy có thêm `DO_TRE_GIAY`. Độ trễ không lấy hiệu hai mốc mới nhất: nếu Mirror không nhận gì từ hôm qua thì hiệu đó ra hàng chục nghìn giây, dù thay đổi thật chỉ mới chờ vài phút.
- **`SO_CONG_DAN` và `CON_SOT` đi cùng nhau.** Hai bên có cùng số người và C360 không có ai thừa, nên tập người ở hai bên trùng nhau hoàn toàn.
- **Độc lập với C360.** Kiểm tra `NHIEU_HO_MAU` viết lại bộ lọc và thứ tự chọn dòng theo Đề, không dùng lại view 04 / 05. Nếu dùng lại view mà view sai thì đối soát cũng sai theo và vẫn báo khớp.
- **Mẫu có cả ca khó.** Mẫu được chọn trong số người có từ 2 hộ, tính cả dòng bị loại. Như vậy có cả người có dòng mới nhất bị lọc, phải lấy dòng cũ hơn, và người không còn dòng hợp lệ nào, phải vắng mặt trên C360. Mẫu chọn ngẫu nhiên, nên chạy nhiều lần thì phủ được nhiều người hơn.
- **Cùng một thời điểm đọc.** Mỗi chỉ tiêu là một câu `INSERT ... SELECT` đọc cả hai bên, nên Oracle cho hai bên cùng một thời điểm đọc. Giữa các câu thì không như vậy: khi CDC hoặc Near Real-time đang ghi, kết quả có thể lệch tạm thời. Chạy lại sau 1–2 phút để phân biệt lệch thật với trễ.
- **So sánh có giá trị NULL.** Giá trị gốc được so bằng `DECODE`, để NULL = NULL được coi là khớp. Với điều kiện CCCD, phải bọc `NVL` trước `REGEXP_LIKE`: `NOT REGEXP_LIKE(NULL, ...)` cho kết quả "không biết". Lần chạy đầu thiếu chỗ này nên báo nhầm 746/1.000 người không khớp.
- **Lỗi giữa chừng.** Procedure rollback các dòng đã ghi, ghi một dòng `RECON_RUN` với kết quả `LOI` kèm thông báo lỗi, rồi báo lỗi ra ngoài. Danh sách mã trong `GHI_CHU` được cắt ngắn (`LISTAGG ... ON OVERFLOW TRUNCATE`), vì với mẫu 10.000 người danh sách này từng vượt giới hạn 4.000 ký tự (ORA-01489).

### Kiểm chứng 22/12 (dữ liệu sau Script 2, 109.391 dòng nguồn)
- **Dữ liệu sạch:** tất cả đạt. Số dòng khớp ở cả 27 mã tỉnh. C360 có 99.499 dòng, trong đó 44.960 dòng không có cờ nào. Với mẫu 10.000 người thì mẫu phủ hết 5.055 người có nhiều hộ, chạy khoảng 1 giây.
- **Ghi sai thẳng vào C360:** đổi một người sang hộ cũ và thêm một người không có ở Mirror. Kết quả lệch: `SO_CONG_DAN` 99.499 so với 99.500; `NHIEU_HO_MAU` chỉ ra đúng mã đã sửa; `CON_SOT` chỉ ra đúng mã đã thêm. Sau khi xóa người thêm và đẩy người bị sửa vào Queue, job mỗi phút ghi lại đúng và lần chạy sau đạt.
- **Tắt Connect rồi sửa CCCD 3 người ở nguồn:** chỉ `DO_TRE_GIAY` lệch (199 giây), `SO_DONG` vẫn đạt. Bật lại Connect thì khoảng 2 phút sau tất cả đạt, độ trễ 0, và cả 3 thay đổi đã sang C360.

## Bước 7. BI và API

### 7.1 Dashboard BI — `sql/bi/`, `docker/superset/`
Đề Phần 3 mục 2: tạo Data Mart hoặc View, nối công cụ BI, dựng 3 nhóm biểu đồ. Khi nghiệm thu, sau 1–2 phút kể từ lúc đẩy biến động, báo cáo BI phải cập nhật đúng (Đề mục 5).

**Chọn View, không dùng bảng tổng hợp.** Bảng tổng hợp cần một job làm mới, và độ trễ của job đó cộng thêm vào thời gian 1–2 phút. View tính lại mỗi lần được truy vấn nên luôn khớp với C360. C360 khoảng 100.000 dòng, gộp nhóm trực tiếp vẫn nhanh. View đọc C360 và Sync Log, không đọc Mirror.

**Các view** (`sql/bi/01_bi_views.sql`, schema `DHUB`)

| Nhóm | View | Mỗi dòng là | Cột chính |
|---|---|---|---|
| 1. Nhân khẩu theo địa bàn | `V_BI_NHAN_KHAU` | Tổ hợp tỉnh × xã × nhóm tuổi × giới tính × tình trạng sống | mã và tên tỉnh, mã và tên xã, `NHOM_TUOI`, `GIOI_TINH`, `TINH_TRANG_SONG`, `SO_NGUOI` |
| | `V_BI_DINH_DANH` | Tỉnh × loại giấy tờ | mã và tên tỉnh, `LOAI_GIAY_TO`, `SO_NGUOI`, `TY_LE` (% trong tỉnh) |
| 2. Chất lượng dữ liệu | `V_BI_DQ_CO` | Một cờ lỗi, thêm một dòng `SACH_HOAN_TOAN` (không có cờ nào) | `CO_LOI`, `THU_TU` (thứ tự hiển thị cố định, `SACH_HOAN_TOAN` = 0), `SO_DONG`, `TONG_DONG`, `TY_LE` |
| | `V_BI_DQ_TINH` | Một tỉnh | mã và tên tỉnh, `TONG_DONG`, `SO_DONG_LOI` (có ít nhất 1 cờ), `TY_LE_LOI` |
| 3. Giám sát đồng bộ | `V_BI_SYNC` | Một lô trong Sync Log | `LOAI`, `BAT_DAU`, `PHUT` (cắt về phút), `TRANG_THAI`, `SO_KHOA`, `SO_MERGE`, `SO_DELETE`, `THOI_GIAN_GIAY`, `LOI` |

**Quy tắc tính**
- **Tên địa bàn:** tỉnh nối với `V_C360_DM_TINH_HL` theo mã 3 số (`'001'` tương ứng `'01'` của danh mục), xã nối với `V_C360_DM_XA_HL` theo mã 5 số. Người không map được tỉnh hoặc xã (`MA_TINH` / `MA_XA` là NULL) được xếp vào nhóm `(khong xac dinh)`, không bỏ đi. Nhờ vậy tổng trên dashboard luôn bằng số dòng C360.
- **Nhóm tuổi:** tuổi = năm hiện tại − 4 ký tự đầu của `NGAY_SINH`, vì cột này có thể chỉ có năm (`YYYY`) hoặc năm tháng (`YYYYMM`). Chia theo khoảng 10 năm (`0-9`, `10-19`, ..., `80+`). `NGAY_SINH` là NULL (có cờ `NGAY_SINH_LOI`) thì xếp vào `Khong ro`.
- **Giới tính, tình trạng sống:** quy ước của dữ liệu giả lập là `GIOI_TINH` `'1'` = Nam, `'0'` = Nữ; `IS_ALIVE` `'1'` = Còn sống, `'0'` = Đã mất. Giá trị khác xếp vào `Khong ro`.
- **Loại giấy tờ** (Đề: "đã có Số định danh / CCCD 12 số hợp lệ so với số chưa có (chỉ mới có CMND 9 số hoặc trống)"):
  - `CO_DINH_DANH`: `SO_DINH_DANH` khác NULL (đã chuẩn hóa 12 số ở view 05).
  - `CHI_CMND_9_SO`: chưa có định danh, `SO_CMTND_GOC` là 9 chữ số.
  - `TRONG`: các trường hợp còn lại. Trên dữ liệu 22/12, mọi người thuộc nhóm này đều có `SO_CMTND_GOC` là NULL (7.869 người; sau khi dựng lại bằng danh mục thật là 7.618), đúng với chữ "trống" của Đề.
  - Biểu đồ của Đề là "đã có" so với "chưa có", nên `CHI_CMND_9_SO` và `TRONG` cộng lại thành phần "chưa có", nhưng vẫn để tách riêng để thấy rõ thành phần.
- **Cờ lỗi:** 9 cờ giống bước đối soát, đếm bằng cách so khớp cả mã cờ (`';'||DQ_FLAGS||';'`). Tỷ lệ tính trên tổng số dòng C360. Một dòng có thể mang nhiều cờ, nên tổng các tỷ lệ có thể vượt 100%.
- **Sync Log:** Đề yêu cầu lịch sử các lô Near Real-time, nên biểu đồ lọc `LOAI = 'NEAR_REAL_TIME'`. View vẫn giữ dòng `FULL_LOAD` để tra cứu khi cần.
  - Một phút có thể có nhiều lô (mỗi lô tối đa 5.000 dòng Queue). "Số khóa biến động mỗi phút" là tổng `SO_KHOA` theo `PHUT`; "thời gian xử lý mỗi lô" thì xem theo từng dòng.
  - Procedure chỉ ghi log khi lô có khóa. Phút không có biến động thì không có dòng, nên biểu đồ theo phút sẽ có khoảng trống.
  - Lô lỗi có `TRANG_THAI = 'LOI'` và nội dung lỗi ở `LOI`.

**Dashboard `HGD C360`: 13 biểu đồ, 3 tab, tự làm mới mỗi 60 giây**

Các view đã gộp sẵn, nên mọi metric dùng `SUM` của cột số, không dùng `COUNT(*)`: `COUNT(*)` đếm số nhóm, không phải số người. Số hiển thị đầy đủ (định dạng `,d`), không rút gọn kiểu `33k`.

| Tab | Biểu đồ | Loại | Dataset |
|---|---|---|---|
| N1 - Nhân khẩu & định danh | Số người theo tỉnh | Bar | `V_BI_NHAN_KHAU` |
| | Tình trạng sống | Pie | `V_BI_NHAN_KHAU` |
| | Nhóm tuổi theo giới tính (cột chồng) | Bar | `V_BI_NHAN_KHAU` |
| | Tỷ lệ định danh theo tỉnh (cột chồng 100%, contribution theo hàng) | Bar | `V_BI_DINH_DANH` |
| | Số người theo xã | Table | `V_BI_NHAN_KHAU` |
| N2 - Chất lượng dữ liệu | Tỷ lệ dòng sạch (%) | Big Number | `V_BI_DQ_CO`, lọc `SACH_HOAN_TOAN` |
| | Số dòng theo cờ lỗi (cột ngang) | Bar | `V_BI_DQ_CO` |
| | Bảng cờ lỗi: số dòng và tỷ lệ % | Table | `V_BI_DQ_CO` |
| | Tỷ lệ lỗi theo tỉnh (%), sắp giảm dần | Bar | `V_BI_DQ_TINH` |
| N3 - Giám sát đồng bộ | Lô Near Real-time theo phút: số khóa, MERGE, DELETE | Line | `V_BI_SYNC`, lọc `NEAR_REAL_TIME` |
| | Thời gian xử lý mỗi lô (giây) | Line | `V_BI_SYNC`, lọc `NEAR_REAL_TIME` |
| | Lịch sử các lô | Table | `V_BI_SYNC` |
| | Các lô lỗi | Table | `V_BI_SYNC`, lọc `TRANG_THAI = 'LOI'` |

**Triển khai Superset** (`docker/superset/`)
- Một container, profile `bi` trong compose. Image tự build từ `apache/superset:6.1.0` (`Dockerfile`), thêm driver `oracledb` (thin mode, không cần Oracle Client). Metadata lưu SQLite trên volume `superset-home`, không dùng Redis hay Celery. RAM đo được lúc rảnh: khoảng 250 MB.
- Superset 6.1 dùng SQLAlchemy 1.4, dialect Oracle của bản này gọi module `cx_Oracle`. `superset_config.py` đăng ký `oracledb` dưới tên `cx_Oracle`, theo cách tài liệu python-oracledb hướng dẫn cho SQLAlchemy 1.4.
- `start.sh` chạy mỗi lần khởi động và chạy lại được nhiều lần: nâng cấp metadata, tạo admin (`SUPERSET_ADMIN_USER` / `SUPERSET_ADMIN_PASSWORD`), nạp dashboard đã export (chỉ lần đầu, xem dưới), khai báo kết nối `HGD_C360` bằng user chỉ đọc, rồi chạy web server ở cổng 8088.
- **Đáp ứng yêu cầu 1–2 phút:** tắt cache dữ liệu (`DATA_CACHE_CONFIG` là `NullCache`), nên mỗi lần làm mới đều đọc số mới từ view (mỗi view khoảng 0,03–0,35 giây). Dashboard tự làm mới mỗi 60 giây. Tổng độ trễ = CDC (khoảng 10 giây) + job C360 (tối đa 1 phút) + chu kỳ làm mới dashboard (tối đa 1 phút).
- Kết nối Oracle bằng user `BI_RO`, chỉ có quyền `SELECT` trên 5 view `V_BI_*`. Tên và mật khẩu lấy từ `BI_USER` / `BI_PASSWORD` trong `docker/.env`. User tạo bằng `sql/bi/00_bi_user.sql` (SYS), quyền cấp ở cuối `sql/bi/01_bi_views.sql`. Superset không ghi được vào C360.
- **Kiểu số trong view:** cột tỷ lệ và thời gian có phần thập phân được ép sang `BINARY_DOUBLE`. Kiểu `NUMBER` có phần lẻ được driver trả về dạng `Decimal`, Superset gửi sang trình duyệt thành chuỗi (`'55.06'`), và khi sắp xếp theo chuỗi thì `'100'` đứng trước `'53.17'`.
- **Export dashboard để dựng lại trên máy khác:** `docker/superset/dashboard/` là bản export dạng YAML của Superset (1 dashboard, 13 biểu đồ, 5 dataset, 1 kết nối DB), được chép vào image.
  - `start.sh` chỉ nạp bản export **một lần** trên mỗi volume, đánh dấu bằng file `.dashboard_imported`. Từ lần khởi động thứ hai trở đi không nạp lại, nên không ghi đè những gì đã sửa trên giao diện.
  - Volume chưa có file đánh dấu (kể cả volume dựng bằng `start.sh` trước 23/12) cũng được nạp ở lần khởi động đầu tiên với image mới. Lệnh import ghi đè dashboard có cùng `uuid` theo bản export, nên những gì sửa trên giao diện sau lần export gần nhất sẽ mất.
  - Bản export do Superset che mật khẩu (`XXXXXXXXXX`), nhưng lệnh import đòi mật khẩu thật khi tạo kết nối mới. Vì vậy `start.sh` đóng gói một bản tạm trong container, thay dòng `sqlalchemy_uri` bằng URI ghép từ biến môi trường, import xong thì xóa ngay (lỗi giữa chừng cũng xóa). Repo không chứa mật khẩu.
  - URI được ghép thẳng, không mã hóa URL (cả ở bước import lẫn `set-database-uri`), nên `BI_PASSWORD` không được chứa ký tự đặc biệt của URL (`@ : / % # ?`).
  - Thứ tự: import trước, `set-database-uri` sau. Lần khởi động nào `set-database-uri` cũng ghi lại URI từ biến môi trường, nên đổi mật khẩu trong `docker/.env` rồi khởi động lại là kết nối nhận mật khẩu mới.
  - Sửa dashboard trên giao diện xong thì export lại vào thư mục này để repo khớp với dashboard.

**Kiểm chứng 22/12**
- Cả 13 biểu đồ chạy được trên Oracle qua API dữ liệu của Superset. Tổng số người của các biểu đồ nhóm 1 đều bằng 99.499 = số dòng C360.
- Số dòng từng cờ ở `V_BI_DQ_CO` bằng kết quả nhóm `CHAT_LUONG` của lần đối soát gần nhất. `CHI_CMND_9_SO` + `TRONG` = 11.838 + 7.869 = 19.707 = số người mang cờ `KHONG_SO_DINH_DANH`.
- **Biến động đủ 4 loại của Đề mục 5** (Script 2: 20 người mới, 5 bổ sung CCCD, 5 sửa mã xã, 5 đổi `MA_CD`, 5 chuyển trạng thái bị loại, 5 xóa hẳn): 45/45 đúng theo manifest. Đối soát sau đó đạt. Số liệu view BI: tổng 99.499 → 99.508 (+19 người mới hợp lệ − 10), `KHONG_SO_DINH_DANH` 19.707 → 19.704, `XA_KHONG_MAP` 11.347 → 11.342. Lô Near Real-time: 50 khóa, 34 MERGE, 15 DELETE.
- **Thời gian:** ghi nguồn lúc 10:59:35 → Queue có 50 khóa trước 10:59:46 → job chạy lúc 11:00:32 → view BI đổi lúc 11:00:40, tức **khoảng 65 giây**. Lần này job vừa chạy xong trước khi ghi nên phải chờ gần trọn 1 phút. Cộng thêm chu kỳ làm mới dashboard (tối đa 60 giây) thì trường hợp xấu nhất khoảng 2 phút.

**Kiểm chứng 23/12** (dữ liệu dựng lại bằng danh mục thật)
- Sau đợt Script 2 cùng ngày (xem 7.2): cả 13 biểu đồ chạy được, tổng số người nhóm 1 bằng 97.671 = số dòng C360.
- **Dựng trên volume trống** (thay cho việc dựng trên máy khác): chạy image mới bằng một container tạm, cổng 8089, cùng máy. Dashboard `HGD C360` tự được nạp; 13/13 biểu đồ chạy bằng kết nối mật khẩu thật, số liệu giống bản gốc; file tạm đã bị xóa. Khởi động lại thì không nạp lần 2.
- Container thật chạy lại bằng image mới: nạp một lần trên volume đang dùng, 13/13 biểu đồ chạy, dashboard cũ vẫn còn.

### 7.2 REST API — `api/`, `sql/api/`
Đề Phần 3 mục 3: bộ index trên C360 và 4 API tra cứu cho hệ thống nội bộ, xác thực `X-API-Key`, Audit Log ghi bất đồng bộ theo lô. Khi nghiệm thu, sau 1–2 phút kể từ lúc đẩy biến động, API phải trả dữ liệu mới, và tra cứu đơn lẻ không được quét full bảng (Đề mục 5).

**Các API** (`api/main.py`, câu SQL ở `api/queries.py`). Tên trường trả về theo Đề: `MA_SO_BHXH` là `MA_CD`, `MA_SO_BHXH_CU` là `MA_CD_OLD`; các trường khác giữ tên cột C360.

| API | Đường dẫn | Scope | Cách làm |
|---|---|---|---|
| 1. Tra cứu theo mã | `GET /api/v1/ca-nhan/{ma}` | `tra_cuu` | Dò 3 tầng trong 1 câu SQL (`UNION ALL`): `MA_CD` → `MA_CD_OLD` → `SO_DINH_DANH`. Câu SQL trả về kết quả của cả 3 tầng, Python chọn tầng đầu tiên có kết quả. Không tìm thấy: 404. Tầng đó khớp từ 2 người trở lên: 409 kèm danh sách ứng viên, không tự chọn |
| 2. Tra cứu theo lô | `POST /api/v1/ca-nhan/tra-cuu-lo` | `tra_cuu_lo` | Tối đa 1.000 mã, quá thì 422. Bỏ mã trùng, mỗi mã trả kết quả riêng như API 1 (200 / 404 / 409) |
| 3. Tìm theo họ tên + ngày sinh | `GET /api/v1/ca-nhan/tim-kiem` | `tim_kiem` | Bỏ dấu họ tên nhập vào bằng đúng biểu thức `HO_TEN_KHONG_DAU` của view 05, viết bằng SQL để hai bên không lệch. Ngày sinh `YYYY` / `YYYYMM` / `YYYYMMDD`, khớp khi một bên là phần đầu của bên kia (nhập `19950815` khớp cả người chỉ có `1995` trên DB). Tối đa 100 dòng, có cờ `con_nua` |
| 4. Bản ghi thay đổi | `GET /api/v1/ca-nhan/thay-doi` | `thay_doi` | Con trỏ là cặp `(SYNC_DATE, ID)` của dòng cuối trang, mã hóa base64. Chỉ trả dòng có `SYSDATE - SYNC_DATE >= 120 giây`. Hết dữ liệu vẫn trả lại con trỏ, lần sau gọi tiếp để lấy phần mới phát sinh |

**Index** (`sql/api/01_c360_indexes.sql`): mỗi cách tra cứu có một index.

| Cách tra | Index |
|---|---|
| API 1 / 2, tầng `MA_CD` | `PK_C360_THONG_TIN_CA_NHAN` (có sẵn ở file 06) |
| API 1 / 2, tầng `MA_CD_OLD` | `IX_C360_MA_CD_OLD` |
| API 1 / 2, tầng `SO_DINH_DANH` | `IX_C360_SO_DINH_DANH` |
| API 3 | `IX_C360_TEN_NGAY_SINH (HO_TEN_KHONG_DAU, NGAY_SINH)` |
| API 4 | `IX_C360_SYNC_DATE_ID (SYNC_DATE, ID)`: đọc theo đúng thứ tự index, đủ trang thì dừng |

**Thiết kế**
- **Con trỏ cần cả `ID`:** Full Load ghi cùng một `SYNC_DATE` cho cả bảng, chỉ dùng `SYNC_DATE` thì không phân trang được. Điều kiện trang sau viết là `SYNC_DATE >= :sd AND (SYNC_DATE > :sd OR ID > :id)`, để Oracle vẫn đi index.
- **Độ trễ an toàn 120 giây** (`API_DO_TRE_GIAY`): lô Near Real-time đang ghi dở chưa COMMIT thì chưa ai thấy. Nếu trả ngay các dòng mới nhất, con trỏ sẽ vượt qua những dòng sắp commit và bỏ sót chúng mãi mãi. Chờ 120 giây thì lô đó đã commit xong.
- **Số tham số trong `IN (...)`:** làm tròn lên 1 / 10 / 100 / 1.000 (điền thêm bằng mã cuối), nên chỉ có 4 câu SQL khác nhau và Oracle dùng lại execution plan. 1.000 cũng là giới hạn phần tử của `IN` trong Oracle (ORA-01795), trùng giới hạn lô của Đề.
- **Xác thực:** header `X-API-Key` được băm SHA-256 rồi tìm trong `DHUB.API_KEY` (chỉ lưu mã băm, `TRANG_THAI = 1`). Thiếu hoặc sai key: 401. Key không có scope của API: 403. Key gốc chỉ nằm trong `docker/.env` (`API_KEY_DEMO` đủ 4 scope, `API_KEY_TRA_CUU` chỉ API 1). Đăng ký bằng `python -m api.dang_ky_key`, thu hồi bằng cách đặt `TRANG_THAI = 0`.
- **Audit Log bất đồng bộ theo lô** (`api/audit.py`): middleware đưa bản ghi vào hàng đợi trong bộ nhớ rồi trả lời ngay. Một luồng nền cứ 2 giây ghi xuống `DHUB.API_AUDIT_LOG` theo lô tối đa 500 dòng, mỗi lô một lần COMMIT.
  - Ghi cả những lần bị từ chối (401 / 403, và 422 do tham số sai). API 2 ghi mỗi mã một dòng, để tra được ai đã tra cứu ai.
  - Ngoại lệ: body của API 2 không phải JSON hợp lệ thì FastAPI trả 422 ngay lúc đọc body, trước bước kiểm key. Lần gọi đó không bị kiểm key (không có key vẫn nhận 422, không phải 401) và không được ghi audit.
  - Đổi lại: tiến trình API bị kill đột ngột thì mất tối đa khoảng 2 giây audit. Tắt bình thường thì ghi nốt phần còn lại.
  - Hàng đợi đầy (50.000 dòng, khi DB chậm) thì bỏ dòng mới, không để audit làm chậm API.
- **User Oracle riêng** (`sql/api/00_api_user.sql`, `02_api_tables.sql`): chỉ `SELECT` C360 và `API_KEY`, chỉ `INSERT` Audit Log; không sửa được C360 hay Mirror. Pool tối đa 4 kết nối.
- **Chống OOM:** API 2 tối đa 1.000 mã, API 3 tối đa 100 dòng, API 4 tối đa 1.000 dòng mỗi trang.
- **Triển khai:** container `api` (profile `api`, image `python:3.11-slim`, giới hạn 256 MB, chạy bằng user `nobody`), cổng 8000, tài liệu tương tác ở `/docs`. Driver dùng API đồng bộ vì bản async lỗi trên Windows (gặp 22/12); FastAPI chạy các hàm `def` trong nhóm luồng riêng nên vẫn phục vụ được nhiều yêu cầu cùng lúc.

**Kiểm chứng 23/12** (dữ liệu dựng lại bằng danh mục thật)
- **Từng tình huống:** không có key 401, thiếu scope 403; tra theo `MA_SO_BHXH` và `SO_DINH_DANH` đều 200; số định danh trùng 2 người trả 409 kèm 2 ứng viên; mã không tồn tại 404; lô 1.000 mã 170 ms, lô 1.001 mã 422; tìm họ tên có dấu và không dấu viết thường đều ra; ngày sinh sai dạng 422; 2 trang liên tiếp của API 4 nối đúng thứ tự. Audit Log ghi đủ 1.016 dòng cho các lần gọi trên.
- **Execution plan** (`EXPLAIN PLAN` đúng câu SQL của API): cả 5 câu (API 1, API 2 với 1.000 mã, API 3, API 4 trang đầu và trang sau) đều là `INDEX UNIQUE SCAN` / `INDEX RANGE SCAN`, không có `TABLE ACCESS FULL`.
- **End-to-end** (Script 2: 20 người mới, 9 kịch bản × 5 người): gọi API cho từng dòng manifest, 65/65 đúng kết quả mong đợi.
  - Người đổi mã: tra bằng mã cũ ra tầng `MA_SO_BHXH_CU`, trả về người mang mã mới. Trước đợt này C360 chưa có `MA_CD_OLD` nào, nên tầng này chỉ thử được ở bước end-to-end.
  - Người bị xóa hoặc chuyển trạng thái bị loại: 404.
  - API 4, đọc từ con trỏ lấy trước lúc đẩy: trả đủ 54 bản ghi vừa thay đổi.
  - Lô Near Real-time chạy khoảng 6 giây sau khi nguồn ghi xong (70 khóa, 54 MERGE, 15 DELETE). Đối soát sau đó đạt (lần 82: 206 chỉ tiêu đạt, 0 lệch; C360 97.671 dòng).

## Bước 8. Điều phối — `airflow/dags/` (chưa làm)
Đưa các job lên DAG: lịch chạy, tham số, retry.
