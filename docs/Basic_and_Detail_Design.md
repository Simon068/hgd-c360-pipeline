# Basic & Detail Design — Pipeline HGD → C360 → BI & API

# B1. Detail Design — Script 1: sinh dữ liệu ban đầu

## 1. Mục tiêu
Sinh dữ liệu giả lập cho 3 bảng danh mục và bảng `VSS.VSS_HO_GD_NHANKHAU`, có cài sẵn các trường hợp dữ liệu thật và dữ liệu lỗi theo Đề P1 mục 1, để Phần 2 có dữ liệu chuẩn hóa và Phần 3 có dữ liệu đối soát.

Yêu cầu:
- Số người theo tham số (50.000 – 200.000)
- Mỗi kiểu dữ liệu bẩn trong Đề đều có mặt, đếm được bằng SQL
- Chạy lại không nhân đôi; cùng tham số + cùng seed thì ra cùng dữ liệu

## 2. Cách chạy

```
python -m generator.seed --persons 50000 --seed 42 --batch 5000
```

| Tham số | Mặc định | Ý nghĩa |
|---|---|---|
| `--persons` | 1000 | Số công dân (`MA_CD` khác nhau) |
| `--seed` | 42 | Seed ngẫu nhiên, để tái lập dữ liệu |
| `--batch` | 5000 | Số dòng mỗi lần `executemany` |
| `--xa-per-tinh` | 20 | Số xã sinh thêm cho mỗi tỉnh, ngoài các xã cố định |

Tỷ lệ lỗi nằm trong `generator/config.py` (mục 6), không truyền qua dòng lệnh.

## 3. Cấu trúc code

```
generator/
  config.py      tham số, tỷ lệ lỗi                    
  db.py          kết nối Oracle từ .env, ghi theo lô    
  catalogs.py    sinh 3 bảng danh mục                   
  citizens.py    sinh công dân "sạch", trùng hộ, lọc    
  anomalies.py   cài dữ liệu bẩn, mỗi kiểu là 1 hàm     
  seed.py        điều phối: xóa → danh mục → người → ghi → in thống kê
sql/source/
  verify_seed.sql  kiểm chứng dữ liệu sau khi sinh
```

Thứ tự chạy trong `seed.py`:
1. `TRUNCATE` 4 bảng nguồn (bảo đảm chạy lại không nhân đôi)
2. Sinh và ghi danh mục
3. Sinh người sạch → nhân bản trùng hộ → gán trạng thái nghiệp vụ
4. Áp dữ liệu bẩn
5. Ghi bảng nhân khẩu theo lô, commit mỗi lô
6. In số dòng từng bảng và số dòng từng kiểu bẩn

Nguyên tắc sinh: **sinh giá trị đúng trước, làm bẩn sau.** Mỗi người có địa chỉ, ngày sinh, giấy tờ đúng; hàm trong `anomalies.py` biến đổi giá trị đó thành dạng lỗi theo tỷ lệ. Nhờ vậy mỗi dòng bẩn vẫn biết "đúng ra phải là gì", dễ kiểm tra kết quả chuẩn hóa ở Phần 2.

## 4. Danh mục

### 4.1 Địa bàn `VSS_DM_DBHC`
Danh mục là **tập nhỏ có chủ đích** (fixture cố định) cộng thêm xã sinh tự động cho đủ số lượng. Mã xã là giả lập.

Tỉnh (`MA_CHA` NULL, `TINH_TRANG = '1'`, `STATUS = '1'`):

| `MA_DBHC` | Tên | `MA_DBHC_SN` | Dùng cho ca |
|---|---|---|---|
| `01TTT` | Hà Nội | `01` | Tỉnh không sáp nhập |
| `33TTT` | Hưng Yên | `33;34` | Tỉnh sáp nhập (Thái Bình cũ `34`) |
| `38TTT` | Thanh Hóa | `38` | Tỉnh không sáp nhập |
| `79TTT` | TP.HCM | `79;74;77` | Tỉnh sáp nhập nhiều tỉnh cũ |
| `97TTT` | Bộ Quốc phòng | `97` | Mã đặc biệt Đề nêu |
| `98TTT` | Bộ Công an | `98` | Mã đặc biệt Đề nêu |

Xã cố định (`MA_CHA` = mã tỉnh):

| `MA_DBHC` | Tỉnh | `MA_DBHC_SN` | Dùng cho ca |
|---|---|---|---|
| `00004` | `01TTT` | `00013;00004;00019` | Xã gộp (ví dụ của Đề) |
| `00007` | `01TTT` | `00025;00028` | Mơ hồ **cùng tỉnh**: `00028` |
| `00010` | `01TTT` | `00028;00031` | (cặp với dòng trên) |
| `12457` | `33TTT` | `12457;12460` | Xã gộp thuộc tỉnh sáp nhập |
| `12466` | `33TTT` | `12466;12470` | Mơ hồ **khác tỉnh**: `12470` |
| `26740` | `79TTT` | `26740;12470` | (cặp với dòng trên) |
| `14800` | `38TTT` | `14800` | Xã không sáp nhập |

Xã sinh thêm: mỗi tỉnh 01/33/38/79 thêm `--xa-per-tinh` xã (mặc định 20), mã 5 số không trùng fixture, `MA_DBHC_SN` = chính nó.

Dòng **hết hiệu lực** (đề xuất, suy ra từ P2 mục 2 "View lọc danh mục đang hiệu lực"): tỉnh cũ `34TTT` và xã cũ `00013` với `TINH_TRANG = '0'`, `NGAY_HET_HIEU_LUC` = 01/07/2025.

### 4.2 Dân tộc `VSS_DM_DANTOC`
- Khoảng 10 dân tộc, `MA` 2 ký tự, đủ 5 cột `NOT NULL`
- Một số mã có **2 dòng lịch sử**: dòng cũ có `NGAY_HET_HL`, dòng mới `NGAY_HET_HL` NULL, khác `ID`
- Nhân khẩu trỏ vào `ID` (cả dòng cũ lẫn dòng mới)

### 4.3 Quốc tịch `VSS_DM_QUOC_TICH`
- Khoảng 10 quốc gia, bắt buộc có `ID = 233, MA = 'VN', TEN = 'Việt Nam'`
- `MA` không trùng (bảng không có ràng buộc unique, generator tự bảo đảm)

## 5. Nhân khẩu

### 5.1 Cột được điền
Chỉ điền các cột Phần 2, 3 dùng tới; còn lại NULL (đề xuất, Đề không quy định).

| Nhóm | Cột |
|---|---|
| Định danh | `MA_CD` (10 số, duy nhất), `MA_HO_GD`, `ID`, `MA_CD_OLD` (NULL) |
| Nhân thân | `HO_TEN`, `HO_TEN_UNSIGNED`, `GIOI_TINH`, `NGAY_SINH`, `QUOC_TICH`, `DM_DAN_TOC_ID`, `IS_ALIVE` |
| Giấy tờ, liên hệ | `SO_CCCD`, `SO_CMTND`, `PHONE_NUMBER` |
| Địa chỉ | `MA_TINH`, `MA_XA`, `MA_TINH_LH`, `MA_XA_LH`, `MA_TINH_KS`, `MA_XA_KS`, `DIA_CHI` |
| Hộ | `ISCHU_HO`, `QH_CHU_HO` |
| Trạng thái | `TYPEID`, `TRANG_THAI_DUYET` |
| Thời gian | `CREATED_DATE`, `MODIFY_DATE` |

### 5.2 Trạng thái nghiệp vụ
- **Trùng hộ**: một phần người có 2–3 dòng, mỗi dòng `MA_HO_GD` và `MODIFY_DATE` khác nhau
- **Đề xuất thêm** (suy ra từ P2 mục 1, để kiểm thử quy tắc khử trùng):
  - Trùng `MODIFY_DATE`, khác `CREATED_DATE` / `ID`
  - Dòng mới nhất không hợp lệ (C360 phải lấy dòng cũ hơn)
- **Lọc nghiệp vụ 2–3% dòng**: `TYPEID` ∈ `GT, GM, GG, GK` hoặc `TRANG_THAI_DUYET` ∈ `1, 3, 4`
- Dòng hợp lệ: `TYPEID` NULL; `TRANG_THAI_DUYET` NULL, `0` hoặc `2`

## 6. Tỷ lệ dữ liệu bẩn (mặc định, sửa trong `config.py`)
Đề chỉ chốt tỷ lệ lọc nghiệp vụ; các tỷ lệ khác là đề xuất.

| Trường | Phân bố |
|---|---|
| Trùng hộ | 5% người; trong đó 1% trùng `MODIFY_DATE`, 1% dòng mới nhất không hợp lệ |
| Lọc nghiệp vụ | 2,5% dòng (nửa `TYPEID`, nửa `TRANG_THAI_DUYET`) |
| `MA_TINH` (mỗi nhóm địa chỉ) | `NNTTT` 85% (trong đó mã cũ 5%) · `0NN` 4% · `N/NN` 4% · rỗng 4% · sai 3% |
| `MA_XA` (mỗi nhóm địa chỉ) | hiện hành 80% · mã cũ 6% · mất số 0 4% · mơ hồ 3% · tỉnh lệch xã 3% · sai / NULL 4% |
| `NGAY_SINH` | đủ 85% · chỉ năm 5% · năm-tháng 4% · sai lịch / năm vô lý 3% · NULL 3% |
| CCCD / CMND | 12 số 80% · chỉ CMND 9 số 12% · NULL 8% |
| `PHONE_NUMBER` | chuẩn 75% · `84…` 5% · `840…` 5% · thiếu 0 5% · có khoảng trắng 5% · sai 5% |
| `QUOC_TICH` | `VN` 85% · `233` 10% · `XX` 3% · quốc tịch khác 2% |
| `DM_DAN_TOC_ID` | hợp lệ 97% · `9999` 3% |
| Họ tên thừa khoảng trắng | 5% |

## 7. Bảng truy vết: ca kiểm thử → kết quả mong đợi ở C360

| Ca | Giá trị nguồn | Mong đợi ở C360 |
|---|---|---|
| Tỉnh mã cũ | `MA_TINH = '34TTT'` | `033`, nguồn map `SAP_NHAP` |
| Tỉnh 3 số | `'079'` | `079` |
| Tỉnh 1–2 số | `'1'` | `001` |
| Tỉnh rỗng / sai | `'00TTT'`, `'99TTT'` | NULL, cờ `TINH_KHONG_MAP` (nếu xã không suy ra được tỉnh) |
| Xã mã cũ | `'00013'` | `00004`, `SAP_NHAP` |
| Xã mất số 0 | `'4'` | `00004` |
| Xã mơ hồ cùng tỉnh | `'00028'` | `MA_XA` NULL, `MA_TINH = 001`, cờ `XA_MO_HO` |
| Xã mơ hồ khác tỉnh | `'12470'` | `MA_XA` NULL, `MA_TINH` NULL, cờ `XA_MO_HO` |
| Tỉnh lệch xã | `MA_XA = '00004'`, `MA_TINH = '79TTT'` | `MA_TINH = 001`, cờ `TINH_LECH_XA` |
| Ngày sinh chỉ năm | `19950000` | `1995` |
| Ngày sinh năm-tháng | `199508` | `199508` |
| Ngày sinh sai lịch | `19950230` | NULL, `NGAY_SINH_GOC` giữ gốc, cờ `NGAY_SINH_LOI` |
| Chỉ CMND 9 số | `SO_CMTND = '123456789'` | không có số định danh, cờ `KHONG_SO_DINH_DANH` |
| SĐT `84…` | `'84912345678'` | `0912345678` |
| SĐT sai | `'12345'` | NULL, cờ `SDT_LOI` |
| Quốc tịch ID | `'233'` | `VN` – Việt Nam |
| Dân tộc không tồn tại | `9999` | cờ dân tộc không map |
| Trùng hộ | 3 dòng | 1 dòng, lấy `MODIFY_DATE` mới nhất |
| Dòng mới nhất không hợp lệ | dòng mới `TRANG_THAI_DUYET = 1` | lấy dòng hợp lệ cũ hơn |
| Toàn bộ dòng bị lọc | mọi dòng `TYPEID = 'GT'` | không có trong C360 |

## 8. Hiệu năng
- Ghi bằng `executemany`, lô 5.000 dòng, commit mỗi lô
- Sinh toàn bộ trong bộ nhớ Python rồi ghi theo lô; 200.000 người ≈ 220.000 dòng, đủ nhẹ cho máy 16 GB
- Đo và in thời gian sinh, thời gian ghi

## 9. Kiểm chứng
`sql/source/verify_seed.sql` (13 phần) tự phân loại từng giá trị **dựa trên dữ liệu trong Oracle và danh mục**, không đọc lại kết quả của Python. Tên ca trùng với tag `seed.py` in ra để đối chiếu trực tiếp.

```
docker exec -it oracle sqlplus vss/<SRC_PASSWORD>@//localhost:1521/FREEPDB1 @/opt/sql/source/verify_seed.sql
```

Tiêu chí đạt: mọi ca > 0, không có dòng `khac`, số dòng từng ca khớp thống kê của `seed.py` (riêng `filter_duyet` của SQL = `filter_duyet` + `dup_newest_invalid` của Python).

Kết quả 16/12, `--persons 1000 --seed 42`: 1.074 dòng / 1.000 `MA_CD`, **khớp 100%** ở cả 13 phần.

## 10. Câu hỏi đưa vào QA
- Tỷ lệ dữ liệu bẩn mục 6 có cần theo con số cụ thể nào không (Đề chỉ chốt lọc 2–3%)?
- Có cần ca xã cũ bị tách sang 2 xã **khác tỉnh** không?
- Khoảng năm sinh hợp lý (đề xuất 1900 → năm hiện tại)?
- Dòng có `MA_HO_GD` NULL: có cần cài không, xử lý thế nào ở Mirror?
- `97TTT`, `98TTT` có trong danh mục nhưng chưa có xã nên không công dân nào thuộc 2 mã này. Có cần thêm không?
