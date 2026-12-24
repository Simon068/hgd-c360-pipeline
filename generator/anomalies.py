"""Làm bẩn dữ liệu: mỗi kiểu bẩn trong Đề là một hàm nhỏ.

Nguyên tắc: nhận giá trị đúng -> trả về giá trị lỗi. Tỷ lệ lấy từ config.py.
Mỗi dòng bị làm bẩn được gắn tag trong row["_tags"] để thống kê.
"""
from generator import config

ADDRESS_GROUPS = [("MA_TINH", "MA_XA", ""), ("MA_TINH_LH", "MA_XA_LH", "_lh"),
                  ("MA_TINH_KS", "MA_XA_KS", "_ks")]


def pick(rng, dist):
    """Bốc thăm 1 khóa theo tỷ lệ, vd {'current': 0.8, 'old': 0.06, ...}."""
    return rng.choices(list(dist), weights=list(dist.values()))[0]


# ---------- Mã tỉnh ----------
def tinh_0nn(tinh):                 # '01TTT' -> '001'
    return "0" + tinh[:2]


def tinh_n_nn(rng, tinh):           # '01TTT' -> '01' hoặc '1'
    return rng.choice([tinh[:2], str(int(tinh[:2]))])


def tinh_empty(rng):
    return rng.choice(["00TTT", "000", "00", None])


def tinh_invalid():
    return "99TTT"


def base_tinh(rng, tinh_moi, lookups):
    """Từ mã tỉnh mới (NNTTT), có thể đổi sang mã tỉnh cũ đã sáp nhập vào nó (33TTT -> 34TTT)."""
    olds = lookups["old_tinh"].get(tinh_moi)
    if olds and rng.random() < config.MA_TINH_OLD_CODE_RATE:
        return rng.choice(olds), True
    return tinh_moi, False


def dirty_tinh(rng, tinh, lookups):
    kind = pick(rng, config.MA_TINH_DIST)
    if kind == "empty":
        return tinh_empty(rng), "tinh_empty"
    if kind == "invalid":
        return tinh_invalid(), "tinh_invalid"

    base, is_old = base_tinh(rng, tinh, lookups)    # chọn mã gốc trước, áp định dạng sau
    if kind == "nnttt":
        return base, ("tinh_old_code" if is_old else None)
    if kind == "0nn":
        value, tag = tinh_0nn(base), "tinh_0nn"       # 34TTT -> '034' (ví dụ của Đề)
    else:
        value, tag = tinh_n_nn(rng, base), "tinh_n_nn"  # 34TTT -> '34' (ví dụ của Đề)
    return value, tag + ("_old" if is_old else "")


# ---------- Mã xã (có thể đổi cả tỉnh để giữ nhất quán) ----------
def xa_lost_zero(xa):               # '00004' -> '4'
    return str(int(xa))


def dirty_address(rng, row, tinh_col, xa_col, suffix, lookups):
    tinh, xa = row[tinh_col], row[xa_col]
    kind = pick(rng, config.MA_XA_DIST)
    tags = []

    if kind == "old":
        xa, _, tinh = rng.choice(lookups["old_xa"])
    elif kind == "lost_zero":
        old_zero = [(t, x) for x, _, t in lookups["old_xa"] if x.startswith("0")]
        if old_zero and rng.random() < config.XA_LOST_ZERO_OLD_RATE:
            tinh, xa = rng.choice(old_zero)             # mã cũ '00013' -> '13' (ví dụ của Đề)
            kind = "lost_zero_old"
        elif not xa.startswith("0"):
            tinh, xa = rng.choice([(t, x) for t, x in lookups["current_xa"] if x.startswith("0")])
        xa = xa_lost_zero(xa)
    elif kind == "ambiguous":
        xa = rng.choice(list(lookups["ambiguous_xa"]))
        tinh = rng.choice(lookups["ambiguous_xa"][xa])
    elif kind == "invalid":
        xa = rng.choice(["00000", "99999", None])

    if kind == "tinh_mismatch":     # xã đúng, tỉnh khai báo là tỉnh khác (giữ dạng NNTTT)
        tinh = rng.choice([t for t in lookups["tinh_codes"] if t != tinh])
    else:
        tinh, tinh_tag = dirty_tinh(rng, tinh, lookups)
        if tinh_tag:
            tags.append(tinh_tag + suffix)

    if kind != "current":
        tags.append(f"xa_{kind}{suffix}")
    row[tinh_col], row[xa_col] = tinh, xa
    row["_tags"].update(tags)


# ---------- Ngày sinh ----------
def dirty_ngay_sinh(rng, row):
    v = row["NGAY_SINH"]
    if v % 10000 == 0:              # dòng hộ cũ đã bị rút gọn còn năm sinh (citizens.py), giữ nguyên
        return
    y, m = v // 10000, (v // 100) % 100
    kind = pick(rng, config.NGAY_SINH_DIST)
    if kind == "year_only":
        row["NGAY_SINH"] = rng.choice([y * 10000, y])               # 19950000 / 1995
    elif kind == "year_month":
        row["NGAY_SINH"] = rng.choice([y * 10000 + m * 100, y * 100 + m])  # 19950800 / 199508
    elif kind == "invalid":
        row["NGAY_SINH"] = rng.choice([y * 10000 + 230, y * 10000 + 431, 17500101,
                                        config.NGAY_SINH_FUTURE])
    elif kind == "null":
        row["NGAY_SINH"] = None
    if kind != "full":
        row["_tags"].add(f"ngay_sinh_{kind}")


# ---------- Giấy tờ, SĐT, quốc tịch, dân tộc, họ tên ----------
def dirty_id_doc(rng, row):
    if row["SO_CCCD"] is None:      # dòng hộ cũ đã bị bỏ CCCD (citizens.py), giữ nguyên
        return
    kind = pick(rng, config.ID_DOC_DIST)
    if kind == "cccd_in_cmnd":      # số CCCD 12 số bị ghi vào ô CMND (Đề Phần 2 mục 3: "xét tiếp SO_CMTND")
        row["SO_CCCD"], row["SO_CMTND"] = None, row["SO_CCCD"]
    elif kind == "cmnd9_only":
        row["SO_CCCD"] = None
        row["SO_CMTND"] = row["SO_CMTND"] or f"{rng.randint(100000000, 999999999)}"
    elif kind == "null":
        row["SO_CCCD"], row["SO_CMTND"] = None, None
    if kind != "cccd12":
        row["_tags"].add(f"id_{kind}")


def dirty_phone(rng, row):
    p = row["PHONE_NUMBER"]                                   # '0912345678'
    kind = pick(rng, config.PHONE_DIST)
    row["PHONE_NUMBER"] = {
        "standard": p,
        "prefix_84": "84" + p[1:],                            # 84912345678
        "prefix_840": "84" + p,                               # 840912345678
        "missing_zero": p[1:],                                # 912345678
        "with_spaces": f"{p[:4]} {p[4:7]} {p[7:]}",          # 0912 345 678
        "invalid": f"{rng.randint(10000, 99999)}",            # 12345
    }[kind]
    if kind != "standard":
        row["_tags"].add(f"phone_{kind}")


def dirty_quoc_tich(rng, row, other_codes):
    kind = pick(rng, config.QUOC_TICH_DIST)
    row["QUOC_TICH"] = {"vn_code": "VN", "vn_id": "233", "invalid": "XX",
                        "other": rng.choice(other_codes)}[kind]
    if kind != "vn_code":
        row["_tags"].add(f"quoc_tich_{kind}")


def dirty_dan_toc(rng, row):
    if rng.random() < config.DAN_TOC_INVALID_RATE:
        row["DM_DAN_TOC_ID"] = 9999
        row["_tags"].add("dan_toc_invalid")


def extra_spaces(name):             # 'Nguyen Van An' -> '  Nguyen   Van   An '
    return "  " + "   ".join(name.split(" ")) + " "


def dirty_name(rng, row):
    if rng.random() < config.NAME_EXTRA_SPACE_RATE:
        row["HO_TEN"] = extra_spaces(row["HO_TEN"])
        row["HO_TEN_UNSIGNED"] = extra_spaces(row["HO_TEN_UNSIGNED"])
        row["_tags"].add("name_extra_space")


def dirty_all(rng, rows, lookups, quoc_tich_rows):
    other_codes = [ma for _, ma, _ in quoc_tich_rows if ma != "VN"]
    for row in rows:
        for tinh_col, xa_col, suffix in ADDRESS_GROUPS:
            dirty_address(rng, row, tinh_col, xa_col, suffix, lookups)
        dirty_ngay_sinh(rng, row)
        dirty_id_doc(rng, row)
        dirty_phone(rng, row)
        dirty_quoc_tich(rng, row, other_codes)
        dirty_dan_toc(rng, row)
        dirty_name(rng, row)

def dup_so_dinh_danh(rng, rows):
    """Suy ra từ Đề Phần 3 mục 3: một số công dân mang CCCD của người khác (2 MA_CD, 1 số định danh).

    Chỉ lấy người có 1 dòng, dòng đó không bị lọc và có CCCD 12 số, để ca này chắc chắn lên C360.
    """
    by_cd = {}
    for r in rows:
        by_cd.setdefault(r["MA_CD"], []).append(r)
    ok = [g[0] for g in by_cd.values()
          if len(g) == 1 and not (g[0]["_tags"] & {"filter_typeid", "filter_duyet"})
          and g[0]["SO_CCCD"] and len(g[0]["SO_CCCD"]) == 12 and g[0]["SO_CCCD"].isdigit()]
    n = round(config.DUP_SO_DINH_DANH_RATE * len(by_cd))
    if n == 0 or len(ok) < 2 * n:
        return
    picked = rng.sample(ok, 2 * n)
    for src, dst in zip(picked[:n], picked[n:]):     # dst nhận CCCD của src
        dst["SO_CCCD"] = src["SO_CCCD"]
        dst["_tags"].add("dup_so_dinh_danh")
