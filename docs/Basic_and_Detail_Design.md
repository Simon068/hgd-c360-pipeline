# Basic & Detail Design — Pipeline HGD → C360 → BI & API

Cập nhật: 18/12.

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
- `sql/cdc/01–04`: bật archivelog, supplemental logging, tăng redo log, tạo user cho Debezium.
- Luồng: Source đọc redo log → topic Kafka → Sink `upsert` / `delete` vào Mirror theo khóa `(MA_CD, MA_HO_GD)`.
- Thứ tự khởi tạo: **Source → Full Load → Sink**, để không mất và không trùng thay đổi.

## Bước 5. Chuẩn hóa C360 — `sql/c360/` (đang làm)

| File | Chức năng | Trạng thái |
|---|---|---|
| `01_dm_views.sql` | View danh mục tỉnh / xã đang hiệu lực | Xong |
| `02_map_tables.sql` | 2 bảng Map: mã tỉnh / xã gốc → mã hiện hành (`HIEN_HANH` / `SAP_NHAP` / `MO_HO`) | Xong |
| `03_refresh_map.sql` | Procedure làm mới Map (`DELETE` + `INSERT` trong 1 transaction) | Xong |
| `04_v_nhankhau_hop_le.sql` | View lọc nghiệp vụ + khử trùng: mỗi `MA_CD` 1 dòng mới nhất | Xong |
| `05` view chuẩn hóa | Làm sạch tỉnh / xã, ngày sinh, SĐT, CCCD, họ tên, dân tộc, quốc tịch; gắn `DQ_FLAGS` | Chưa làm |
| `06_c360_table.sql` | Bảng đích `C360_THONG_TIN_CA_NHAN` (giá trị chuẩn + giá trị gốc) | Xong |
| `07`–`10` | Queue, Sync Control, Sync Log; trigger trên Mirror; procedure Full Load và Near Real-time mỗi phút | Chưa làm |

Luồng: `Mirror → 04 (ai lên C360) → 05 (giá trị gì) → 09 / 10 ghi vào 06`. Danh mục đi nhánh riêng `01 → 03 → 02` để 05 tra cứu.

## Bước 6. Đối soát — `sql/recon/` (chưa làm)
So số dòng Nguồn ↔ Mirror (tổng và theo tỉnh); số công dân hợp lệ Mirror ↔ số dòng C360; thống kê `DQ_FLAGS`.

## Bước 7. BI và API — `api/` (chưa làm)
- BI 3 nhóm: nhân khẩu theo địa bàn, chất lượng dữ liệu, giám sát đồng bộ.
- API 4 endpoint đọc C360, xác thực `X-API-Key`, ghi Audit Log.

## Bước 8. Điều phối — `airflow/dags/` (chưa làm)
Đưa các job lên DAG: lịch chạy, tham số, retry.
