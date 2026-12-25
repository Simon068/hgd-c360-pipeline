# Báo cáo kiểm thử toàn trình

Kịch bản theo Đề tuần 4: sinh dữ liệu ban đầu → Full Load → bật CDC và Near Real-time → đẩy biến động ở nguồn → kiểm tra Mirror, C360, BI, API; chạy đối soát trước và sau biến động.

- **Thời gian chạy:** 25/12/2026, 08:38–08:47.
- **Môi trường:** laptop, Docker. Oracle, Kafka, Connect, Airflow, Superset, API chạy cùng lúc.
- **Kết luận:** mọi bước đều đạt. Còn một điểm tồn tại về index của API 2 (mục 4).

## 1. Tóm tắt

| Bước | Cách chạy | Kết quả |
|---|---|---|
| 1. Sinh dữ liệu ban đầu | Script 1 `generator.seed --persons 50000 --seed 42` | 53.763 dòng, 50.000 công dân; `verify_seed.sql` khớp Script 1 ở mọi ca |
| 2. Full Load + CDC + C360 | DAG `c360_khoi_tao` | 9/9 task đạt; Nguồn = Mirror 53.763 dòng; C360 48.819 dòng |
| 3. Đối soát trước biến động | DAG `c360_doi_soat` (lần 302) | `DAT`; số công dân 48.819 = 48.819 |
| 4. Đẩy biến động | Script 2 `generator.delta` | 50.000 người mới + 9 kịch bản × 100 người; đúng ở nguồn 100% |
| 5. Cập nhật Mirror, C360 | CDC + job Near Real-time | Mirror khớp nguồn sau 46 giây; C360 đủ sau khoảng 1 phút; khớp 50.900 / 50.900 dòng kết quả mong đợi |
| 6. Đối soát sau biến động | DAG `c360_doi_soat` (lần 303) | `DAT`; số công dân 97.469 = 97.469 |
| 7. BI | View `V_BI_*`, 13 biểu đồ Superset | Tổng = số dòng C360; số dòng từng cờ = đối soát; 13/13 biểu đồ chạy |
| 8. API | 4 API qua `X-API-Key` | 17/17 ca đạt |

## 2. Chi tiết

### 2.1 Sinh dữ liệu ban đầu (Script 1)
Trước khi chạy, dừng cả hai connector. Script 1 xóa 4 bảng nguồn rồi ghi lại: nhân khẩu 53.763 dòng (50.000 `MA_CD`, 14.353 hộ), danh mục ĐBHC 15.325, dân tộc 59, quốc tịch 243.

`sql/source/verify_seed.sql` đếm lại độc lập trên DB, khớp số Script 1 in ra ở mọi ca. Ví dụ:

| Ca | Script 1 | `verify_seed.sql` |
|---|---|---|
| Cặp `(MA_CD, MA_HO_GD)` trùng | – | 0 |
| Bị lọc theo `TRANG_THAI_DUYET` | 672 + 25 (dòng mới nhất bị lọc) | 697 |
| Ngày sinh chỉ có năm | 2.499 + 2.382 (dòng cũ của người nhiều hộ) | 4.881 |
| Mã xã mơ hồ (thường trú / `_LH` / `_KS`) | 1.628 / 1.667 / 1.546 | 1.628 / 1.667 / 1.546 |
| Số định danh dùng chung ≥ 2 người | 50 | 50 nhóm |

Các giá trị ví dụ của Đề (`MA_TINH` `34`, `034`, `01`, xã `00013` đã hết hiệu lực...) đều có trong dữ liệu.

### 2.2 Dựng luồng (DAG `c360_khoi_tao`)
Chạy theo thứ tự Source → Full Load → Sink (design Bước 4). Tổng thời gian 106 giây.

| Task | Thời gian | Ghi chú |
|---|---|---|
| `khong_chay_chong`, `tat_near_real_time`, `dung_connector` | 3 giây | |
| `source_doc_lai` | 64 giây | Source đọc lại từ SCN S mới |
| `full_load` | 14 giây | Spark 8 luồng, chụp `AS OF SCN` ≥ S |
| `bat_sink` | 3 giây | |
| `lam_moi_map`, `nap_c360`, `bat_near_real_time` | 5 giây | `C360_FULL_LOAD` 48.819 dòng trong 3,2 giây |

Kết quả:
- Nguồn = Mirror 53.763 dòng, `MINUS` hai chiều 0 / 0; 3 danh mục `MINUS` 0.
- C360 = view 05 = 48.819 dòng, `MINUS` 0 / 0.
- Queue trống, job Near Real-time đang bật, không có object `INVALID`.

### 2.3 Đẩy biến động (Script 2)
Script 2 ghi vào nguồn trong 12,7 giây, xong lúc 08:44:11. Kết quả C360 mong đợi ghi ra `data/delta_20261225_084410.csv` (50.900 dòng).

| Kịch bản | Số người | Thay đổi ở nguồn | C360 mong đợi | Ca của Đề mục 5 |
|---|---|---|---|---|
| `insert_new_batch` | 50.000 | `INSERT` người mới (48.750 hợp lệ) | 48.750 người xuất hiện, 1.250 người bị lọc không xuất hiện | Thêm người mới |
| `insert_new_household` | 100 | `INSERT` dòng ở hộ mới, mới hơn | Lấy hộ và địa chỉ của dòng mới | |
| `update_add_cccd` | 100 | Thêm CCCD 12 số | Gỡ cờ `KHONG_SO_DINH_DANH` | Sửa thông tin làm đổi cờ lỗi |
| `update_fix_xa` | 100 | Mã xã sai → đúng | Gỡ cờ `XA_KHONG_MAP` nhóm thường trú | Sửa thông tin làm đổi cờ lỗi |
| `update_fix_ngay_sinh` | 100 | Ngày sinh sai → đúng | Gỡ cờ `NGAY_SINH_LOI` | Sửa thông tin làm đổi cờ lỗi |
| `update_to_removed` | 100 | `TRANG_THAI_DUYET = 4` hoặc `TYPEID = 'GG'` | Biến mất khỏi C360 | Chuyển trạng thái không hợp lệ |
| `update_approve` | 100 | Duyệt `1` → `2` | Xuất hiện trên C360 | |
| `update_change_ma_cd` | 100 | Đổi `MA_CD`, mã cũ lưu vào `MA_CD_OLD` | Có mã mới, mã cũ biến mất | Đổi `MA_CD` |
| `delete_newest_household` | 100 | Xóa dòng hộ mới nhất | Lùi về dòng hộ cũ | |
| `delete_person` | 100 | Xóa mọi dòng của người đó | Biến mất khỏi C360 | Xóa |

Mọi kịch bản đúng ở nguồn 100/100.

### 2.4 Mirror và C360 sau biến động

| Thời điểm | Sự kiện |
|---|---|
| 08:44:11 | Script 2 ghi xong ở nguồn |
| 08:44:57 | Mirror khớp nguồn (46 giây) |
| 08:45:13 | Lô Near Real-time cuối cùng xong |
| 08:45:18 | Kiểm: Queue trống, C360 97.469 dòng (khoảng 1 phút sau khi nguồn ghi xong) |

- **Sync Log:** 11 lô Near Real-time, tổng 51.000 khóa (50.000 người mới + 900 người của 9 kịch bản + 100 mã cũ), 49.450 `MERGE`, 300 `DELETE` (xóa, chuyển trạng thái, mã cũ). Lô lâu nhất 3,8 giây.
- **Nội dung:** Nguồn = Mirror 103.663 dòng, `MINUS` 0 / 0. C360 = view 05 = 97.469 dòng, `MINUS` 0 / 0.
- **So với kết quả mong đợi:** 50.900 dòng của file manifest, sai 0.
- **Số người khớp phép tính:** 48.819 + 48.750 (mới) + 100 (vừa duyệt) − 100 (xóa) − 100 (chuyển trạng thái) = 97.469.

### 2.5 Đối soát trước và sau biến động
`DHUB.RECON_CHAY` (mẫu 1.000 người), gọi qua DAG `c360_doi_soat`.

| Chỉ tiêu | Lần 302 (trước, 08:43) | Lần 303 (sau, 08:46) |
|---|---|---|
| `SO_DONG` tổng, Nguồn / Mirror | 53.763 / 53.763 | 103.663 / 103.663 |
| `SO_DONG` theo từng `MA_TINH` gốc | 199 / 199 nhóm đạt | 201 / 201 nhóm đạt |
| `DO_TRE_GIAY` | 0 | 0 |
| `SO_CONG_DAN`, Mirror / C360 | 48.819 / 48.819 | 97.469 / 97.469 |
| `NHIEU_HO_MAU` | 1.000 / 1.000 | 1.000 / 1.000 |
| `CON_SOT` | 0 | 0 |
| Kết quả lần chạy | `DAT` | `DAT` |

Câu lệnh `SO_CONG_DAN` (Đề mục 5, trong `sql/recon/02_recon_procedure.sql`):
```sql
SELECT COUNT(DISTINCT MA_CD) FROM DHUB.MIR_VSS_HO_GD_NHANKHAU
WHERE  NVL(TYPEID, 'ZZ') NOT IN ('GT', 'GM', 'GG', 'GK')
  AND  NVL(TRANG_THAI_DUYET, 0) NOT IN (1, 3, 4);
-- so với
SELECT COUNT(*) FROM DHUB.C360_THONG_TIN_CA_NHAN;
```

Thống kê chuẩn hóa của lần 303 (trên 97.469 dòng C360):

| Cờ | Số dòng | Cờ | Số dòng |
|---|---|---|---|
| `SACH_HOAN_TOAN` | 43.666 | `XA_MO_HO` | 8.416 |
| `KHONG_SO_DINH_DANH` | 19.608 | `NGAY_SINH_LOI` | 5.790 |
| `TINH_LECH_XA` | 15.918 | `SDT_LOI` | 4.855 |
| `XA_KHONG_MAP` | 11.120 | `DAN_TOC_KHONG_MAP` | 2.916 |
| `TINH_KHONG_MAP` | 1.131 | `QUOC_TICH_KHONG_MAP` | 2.779 |

### 2.6 BI
- Tổng `SO_NGUOI` của `V_BI_NHAN_KHAU`, `V_BI_DINH_DANH` và `TONG_DONG` của `V_BI_DQ_TINH` đều bằng 97.469 = số dòng C360.
- Số dòng từng cờ ở `V_BI_DQ_CO` (9 cờ + `SACH_HOAN_TOAN`) bằng nhóm `CHAT_LUONG` của đối soát lần 303, lệch 0.
- Câu truy vấn của 13/13 biểu đồ chạy qua Superset không lỗi; `V_BI_SYNC` hiện đủ 11 lô Near Real-time.
- View đọc thẳng C360, dashboard tự làm mới 60 giây, nên dashboard có số mới tối đa 60 giây sau khi C360 cập nhật.

### 2.7 API

| Nhóm | Ca kiểm |
|---|---|
| Xác thực | Không có key → 401; key chỉ có scope `tra_cuu` gọi tìm kiếm → 403; cùng key gọi API 1 → 200 |
| API 1 | Theo `MA_CD`, theo mã cũ (trả người mang mã mới), theo số định danh → 200 đúng người; số định danh dùng chung → 409 kèm đủ ứng viên; người bị xóa ở Script 2 → 404 |
| API 2 | Lô 6 mã (1 mã trùng) → 5 kết quả 200, 200, 200, 409, 404; lô 1.001 mã → 422 |
| API 3 | Họ tên có dấu + `YYYYMMDD`; không dấu, chữ thường, thừa khoảng trắng + `YYYY`; DB chỉ có năm, tìm bằng `YYYYMMDD` → đều ra đúng người; ngày sinh 5 số → 422 |
| API 4 | Đọc hết bằng con trỏ: 60 trang, 59.019 dòng = số dòng C360 có `SYNC_DATE` cũ hơn 120 giây lúc gọi, không trùng, tăng dần; gọi lại bằng con trỏ cuối → 0 dòng; con trỏ sai → 422 |

### 2.8 Tài nguyên
Không container nào bị kill. RAM đo trong lúc chạy: Oracle 2,7 / 4 GB, Kafka 1,0 / 1,5 GB, Airflow (có Spark) 1,57 / 3 GB; Superset chạy cùng lúc.

## 3. Cách kiểm
- Đếm số dòng, `MINUS` hai chiều (Nguồn ↔ Mirror, C360 ↔ view 05), đối chiếu manifest với C360, gọi 4 API và chạy câu truy vấn của từng biểu đồ: dùng script tạm ngoài repo, đọc thẳng DB / API / Superset.
- Đối soát dùng `RECON_CHAY` trong repo; kết quả còn lưu ở `DHUB.RECON_KET_QUA` (`RUN_ID` 302, 303).

## 4. Tồn tại
- **Index API 2:** đo execution plan trên C360 97.469 dòng: API 1, 3, 4 và API 2 đến 500 mã đi index; API 2 với 1.000 mã thì Oracle chọn quét full C360. Chưa xử lý.
