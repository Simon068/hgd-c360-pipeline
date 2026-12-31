# Pipeline HGD → C360

Đồng bộ dữ liệu Hộ gia đình – Nhân khẩu từ Oracle nguồn (VSS) về vùng Mirror (DHUB) bằng Full Load và CDC, chuẩn hóa thành C360 (mỗi công dân 1 dòng), rồi phục vụ đối soát, dashboard BI và REST API. Dữ liệu nhân khẩu là dữ liệu giả lập.

![Kiến trúc tổng thể](docs/images/kien_truc_tong_the.svg)

## Luồng dữ liệu

1. **Nguồn → Mirror:** Spark Full Load nạp lần đầu; sau đó Debezium đọc redo log, đẩy qua Kafka và JDBC Sink ghi vào Mirror.
2. **Mirror → C360:** trigger ghi mã công dân vừa thay đổi vào Queue, job chạy mỗi phút tính lại đúng những người đó. Lọc nghiệp vụ, khử trùng, chuẩn hóa và gắn cờ lỗi `DQ_FLAGS` nằm chung ở view, dùng cho cả Full Load và Near Real-time.
3. **Khai thác:** đối soát 3 tầng, dashboard Superset, 4 API tra cứu.
4. **Điều phối:** 3 DAG Airflow.

| DAG | Lịch | Việc |
|---|---|---|
| `c360_khoi_tao` | Chạy tay | Dựng toàn luồng: Source → Full Load → Sink → C360 |
| `c360_danh_muc` | 00:30 | Đồng bộ 3 bảng danh mục |
| `c360_doi_soat` | 01:00 hoặc chạy tay | Đối soát Nguồn, Mirror, C360 |

## Công nghệ

Oracle 26ai Free, PySpark 3.5, Debezium 3.7.1, Kafka 3.7.1, Airflow 3.4.1, Superset 6.1, FastAPI, Docker Compose.

## Chuẩn bị

- Docker, Python 3.11, Java 17. Máy 16 GB RAM: không bật mọi container cùng lúc.
- `jars/ojdbc11.jar`: tải từ Maven Central (`com.oracle.database.jdbc:ojdbc11`).
- 3 file danh mục `DM_DBHC_*.csv`, `DM_DAN_TOC_*.csv`, `DM_QUOC_TICH_*.csv` đặt ở thư mục gốc. Các file này không có trong repo.
- `docker/.env`: chép từ `.env.example` rồi điền giá trị. Không commit file này.

```bash
python -m venv .venv
.venv/Scripts/python.exe -m pip install -r requirements.txt     # Linux: .venv/bin/python
```

## Cách chạy

Mọi lệnh chạy từ thư mục gốc repo.

**1. Bật Oracle**

```bash
docker compose -f docker/docker-compose.yml up -d
```

**2. Tạo user, bảng, view, procedure.** Chạy các file trong `sql/` theo thứ tự sau. Lệnh đầy đủ và tham số ghi ở đầu mỗi file.

| Thứ tự | Thư mục | User chạy |
|---|---|---|
| 1 | `sql/source/` `00` → `02` | `00` bằng SYS, `01` và `02` bằng VSS |
| 2 | `sql/cdc/` `01` → `04` | SYSDBA trong container |
| 3 | `sql/mirror/01` | DHUB |
| 4 | `sql/c360/` `01` → `10` | DHUB |
| 5 | `sql/recon/` `01` → `02` | DHUB |
| 6 | `sql/bi/` `00` → `02` | `00` bằng SYS, còn lại DHUB |
| 7 | `sql/api/` `00` → `02` | `00` bằng SYS, còn lại DHUB |

Ví dụ (sqlplus sẽ hỏi mật khẩu):

```bash
docker exec -it -e NLS_LANG=.AL32UTF8 oracle sqlplus dhub@//localhost:1521/FREEPDB1 @/opt/sql/mirror/01_mirror_tables.sql
```

**3. Sinh dữ liệu ban đầu (Script 1)**

```bash
.venv/Scripts/python.exe -m generator.seed --persons 50000 --seed 42
```

Script 1 xóa sạch 4 bảng nguồn rồi nạp lại.

**4. Dựng luồng.** Bật Kafka, Debezium, Airflow:

```bash
docker compose -f docker/docker-compose.yml --profile cdc --profile airflow up -d --build
```

Mở http://localhost:8080 (user `admin`), chạy DAG `c360_khoi_tao`. Xong thì chạy `c360_doi_soat` để kiểm số liệu.

**5. Đẩy biến động (Script 2)**

```bash
.venv/Scripts/python.exe -m generator.delta
```

Script 2 thêm người mới, sửa, đổi mã và xóa ở nguồn, rồi ghi kết quả C360 mong đợi ra `data/delta_<thời gian>.csv`. Khi C360 cập nhật xong, chạy lại `c360_doi_soat`.

**6. Mở BI và API**

```bash
docker compose -f docker/docker-compose.yml --profile bi --profile api up -d --build
.venv/Scripts/python.exe -m api.dang_ky_key --ten demo --bien API_KEY_DEMO --scopes tra_cuu,tra_cuu_lo,tim_kiem,thay_doi
```

- Dashboard: http://localhost:8088
- API: http://localhost:8000/docs, gửi key ở header `X-API-Key`

**Chạy trên máy ảo:** mọi cổng chỉ mở trên `127.0.0.1` của máy đó. Mở SSH tunnel từ máy cá nhân rồi vào các địa chỉ `localhost` như trên:

```bash
ssh -i <file_key> -N -L 8080:127.0.0.1:8080 -L 8088:127.0.0.1:8088 -L 8085:127.0.0.1:8085 -L 8000:127.0.0.1:8000 <user>@<dia_chi_may_ao>
```

Cần nối thẳng Oracle, Kafka hay Kafka Connect thì thêm `-L 1521:127.0.0.1:1521`, `-L 9092:127.0.0.1:9092`, `-L 8083:127.0.0.1:8083`.

**Lưu ý:** container chết hoặc máy khởi động lại thì tự bật; muốn tắt hẳn thì `docker stop`. `docker compose down` giữ lại dữ liệu, `docker compose down -v` xóa hết (cả Oracle).

## Cấu trúc thư mục

| Thư mục | Nội dung |
|---|---|
| `docker/` | Compose, cấu hình connector, image Kafka Connect, Superset và Airflow |
| `generator/` | Script 1 (`seed.py`), Script 2 (`delta.py`) |
| `jobs/` | Full Load, điều khiển connector |
| `sql/` | Bảng, view, procedure của từng tầng |
| `airflow/dags/` | 3 DAG |
| `api/` | REST API |
| `docs/` | Thiết kế, báo cáo kiểm thử |

## Kiểm thử

| Lần | Quy mô | Kết quả |
|---|---|---|
| [Batch 01](docs/Bao_cao_kiem_thu.md) | 50.000 công dân | Đối soát đạt |
| [Batch 02](docs/Bao_cao_kiem_thu_batch_02.md) | 1 triệu công dân | Đối soát đạt |
| [Batch 03](docs/Bao_cao_kiem_thu_batch_03.md) | 3 triệu công dân | Đối soát đạt; các vấn đề về tài nguyên và tốc độ ghi ở mục Tồn tại của báo cáo |
| [Batch 04](docs/Bao_cao_kiem_thu_batch_04.md) | 7,9 triệu công dân, Mirror 111 cột | Đối soát đạt |
| [Batch 05](docs/Bao_cao_kiem_thu_batch_05.md) | 7,9 triệu công dân, Mirror 23 cột, code sau khi sửa 26 bug | Đối soát đạt |

Container Airflow được dùng tối đa 8 GB RAM; Full Load từ 3 triệu công dân trở lên cần hơn 3 GB. Oracle Free giới hạn 12 GB dữ liệu.

## Tài liệu

- [Thiết kế tổng quan và chi tiết](docs/Basic_and_Detail_Design.md)
- [Các phần có thể gây lỗi khi chạy](docs/report.md)
- [Tiến độ công việc](docs/Tasks_sprint.md)
