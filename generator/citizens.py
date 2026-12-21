"""Sinh nguoi "sach", nhan ban trung ho, gan trang thai nghiep vu.

Moi dong la mot dict theo ten cot cua VSS_HO_GD_NHANKHAU. Khoa bat dau bang "_"
(vd "_tags") chi dung noi bo de thong ke, khong ghi xuong DB.
Quy uoc gia lap: GIOI_TINH '1' = nam, '0' = nu.
"""
import unicodedata
import uuid
from datetime import datetime, timedelta

from generator import config

PERSON_COLUMNS = [
    "MA_CD", "MA_HO_GD", "ID", "HO_TEN", "HO_TEN_UNSIGNED", "GIOI_TINH", "NGAY_SINH",
    "QUOC_TICH", "DM_DAN_TOC_ID", "IS_ALIVE", "SO_CCCD", "SO_CMTND", "PHONE_NUMBER",
    "MA_TINH", "MA_XA", "MA_TINH_LH", "MA_XA_LH", "MA_TINH_KS", "MA_XA_KS", "DIA_CHI",
    "ISCHU_HO", "QH_CHU_HO", "TYPEID", "TRANG_THAI_DUYET", "CREATED_DATE", "MODIFY_DATE",
]

DAN_TOC_WEIGHTS = {11: 70, 1: 15, 12: 3, 2: 2, 3: 2, 4: 2, 5: 2, 6: 2, 7: 1, 8: 1}

HO = ["Nguyễn", "Trần", "Lê", "Phạm", "Hoàng", "Huỳnh", "Phan", "Vũ", "Võ", "Đặng", "Bùi", "Đỗ"]
DEM = {"1": ["Văn", "Hữu", "Đức", "Minh", "Quang", "Thành"],
       "0": ["Thị", "Ngọc", "Thu", "Thanh", "Phương", "Kim"]}
TEN = {"1": ["An", "Bình", "Cường", "Dũng", "Hải", "Hùng", "Khoa", "Long", "Nam", "Tuấn"],
       "0": ["Anh", "Chi", "Hà", "Hằng", "Hoa", "Lan", "Linh", "Mai", "Ngân", "Trang"]}


def make_name(rng, gender):
    """Ho + dem + ten, vd 'Nguyễn Văn An'."""
    return f"{rng.choice(HO)} {rng.choice(DEM[gender])} {rng.choice(TEN[gender])}"


def unsigned_upper(text):
    """'Nguyễn Văn Ân' -> 'NGUYEN VAN AN'."""
    text = text.replace("đ", "d").replace("Đ", "D")
    text = unicodedata.normalize("NFD", text)
    return "".join(c for c in text if unicodedata.category(c) != "Mn").upper()


def _uuid(rng):
    return str(uuid.UUID(int=rng.getrandbits(128)))


def _random_date(rng, start, end):
    return start + timedelta(seconds=rng.randint(0, int((end - start).total_seconds())))


def _birthday(rng):
    lo, hi = config.BIRTH_YEAR_RANGE
    d = _random_date(rng, datetime(lo, 1, 1), datetime(hi, 12, 31))
    return d.year * 10000 + d.month * 100 + d.day


def make_person(rng, fake, idx, lookups, home=None):
    """home = (MA_HO_GD, tinh, xa, dia_chi) cua ho; None = nguoi nay lap ho moi."""
    tinh, xa = (home[1], home[2]) if home else rng.choice(lookups["current_xa"])
    tinh_lh, xa_lh = (tinh, xa) if rng.random() < 0.8 else rng.choice(lookups["current_xa"])
    tinh_ks, xa_ks = rng.choice(lookups["current_xa"])

    gender = rng.choice(["1", "0"])
    name = make_name(rng, gender)
    ngay_sinh = _birthday(rng)
    yy = (ngay_sinh // 10000) % 100
    created = _random_date(rng, datetime(2015, 1, 1), datetime(2024, 12, 31))

    return {
        "MA_CD": f"01{idx:08d}",                     # 10 so, duy nhat
        "MA_HO_GD": f"HGD{idx:09d}",
        "ID": _uuid(rng),
        "HO_TEN": name,
        "HO_TEN_UNSIGNED": unsigned_upper(name),
        "GIOI_TINH": gender,
        "NGAY_SINH": ngay_sinh,
        "QUOC_TICH": "VN",
        "DM_DAN_TOC_ID": rng.choices(list(DAN_TOC_WEIGHTS), weights=DAN_TOC_WEIGHTS.values())[0],
        "IS_ALIVE": "0" if rng.random() < 0.02 else "1",   # De Phan 3 muc 2: BI phan bo theo IS_ALIVE
        "SO_CCCD": f"0{tinh[:2]}{gender}{yy:02d}{rng.randint(0, 999999):06d}",
        "SO_CMTND": f"{rng.randint(100000000, 999999999)}" if rng.random() < 0.5 else None,
        "PHONE_NUMBER": f"09{rng.randint(0, 99999999):08d}",
        "MA_TINH": tinh, "MA_XA": xa,
        "MA_TINH_LH": tinh_lh, "MA_XA_LH": xa_lh,
        "MA_TINH_KS": tinh_ks, "MA_XA_KS": xa_ks,
        "DIA_CHI": home[3] if home else fake.street_address(),
        "ISCHU_HO": "1", "QH_CHU_HO": "01",
        "TYPEID": None,
        "TRANG_THAI_DUYET": rng.choices([None, 0, 2], weights=[60, 30, 10])[0],
        "CREATED_DATE": created,
        "MODIFY_DATE": _random_date(rng, created, datetime(2026, 12, 1)),
        "_tags": set(),
    }


def make_people(rng, fake, n, lookups, start_idx=1, start_ho=1):
    """De muc 2.1, Phan 1 muc 3: nhieu nguoi chung 1 MA_HO_GD, moi ho dung 1 chu ho.

    So nguoi/ho lay deu trong config.HO_SIZE_RANGE (GIA DINH, De khong cho so lieu).
    Thanh vien dung chung dia chi thuong tru cua chu ho (truoc khi bi lam ban).
    start_idx, start_ho: so thu tu MA_CD / MA_HO_GD dau tien (Script 2 noi tiep sau ma lon nhat).
    """
    people, ho = [], start_ho - 1
    while len(people) < n:
        ho += 1
        size = min(rng.randint(*config.HO_SIZE_RANGE), n - len(people))
        head = make_person(rng, fake, start_idx + len(people), lookups)
        head["MA_HO_GD"] = f"HGD{ho:09d}"
        people.append(head)
        home = (head["MA_HO_GD"], head["MA_TINH"], head["MA_XA"], head["DIA_CHI"])
        for _ in range(size - 1):
            p = make_person(rng, fake, start_idx + len(people), lookups, home)
            p["MA_HO_GD"] = home[0]
            p["ISCHU_HO"], p["QH_CHU_HO"] = "0", rng.choice(["02", "03", "04"])
            people.append(p)
    return people


def _n_at_least_one(rate, total):
    return max(1, round(rate * total)) if total else 0


def degrade_older_row(rng, row):
    """Dong ho cu hon kem day du hon dong moi nhat (thieu CCCD va/hoac chi co nam sinh).

    De Phan 3 kiem tra C360 lay dung "dia chi, SO_CCCD, ngay sinh" cua dong MODIFY_DATE moi nhat:
    cac dong phai khac nhau thi phep kiem tra moi co y nghia. Luon doi it nhat 1 truong.
    """
    no_cccd = rng.random() < config.DUP_OLDER_DEGRADE_RATE
    year_only = rng.random() < config.DUP_OLDER_DEGRADE_RATE
    if not (no_cccd or year_only):
        no_cccd, year_only = rng.choice([(True, False), (False, True)])
    if no_cccd:
        row["SO_CCCD"] = None
        row["_tags"].add("dup_older_no_cccd")
    if year_only:
        row["NGAY_SINH"] = (row["NGAY_SINH"] // 10000) * 10000
        row["_tags"].add("dup_older_year_only")


def duplicate_households(rng, people, lookups):
    """Mot phan nguoi co 2-3 dong o cac ho khac nhau. Tra ve danh sach dong."""
    dup_people = rng.sample(people, _n_at_least_one(config.DUP_PERSON_RATE, len(people)))
    n_newest_bad = _n_at_least_one(config.DUP_NEWEST_INVALID_RATE, len(dup_people))
    bad_set = {p["MA_CD"] for p in dup_people[:n_newest_bad]}
    floor = datetime(2015, 1, 2)

    rows = list(people)
    heads = [p for p in people if p["ISCHU_HO"] == "1"]
    for p in dup_people:
        used = {p["MA_HO_GD"]}
        group = [p]
        n_extra = rng.choice([1, 2])                     # them 1-2 dong -> 2-3 dong (De Phan 1 muc 1)
        offsets = sorted(rng.sample(range(1, 901), n_extra))   # so ngay lui, khac nhau
        for i, days in enumerate(offsets):
            extra = dict(p, _tags=set())
            host = rng.choice(heads)                     # nhap vao 1 ho khac da co chu ho
            while host["MA_HO_GD"] in used:
                host = rng.choice(heads)
            used.add(host["MA_HO_GD"])                   # (MA_CD, MA_HO_GD) khong trung (De muc 2.1)
            extra["MA_HO_GD"] = host["MA_HO_GD"]
            extra["ID"] = _uuid(rng)
            extra["ISCHU_HO"], extra["QH_CHU_HO"] = "0", rng.choice(["02", "03", "04"])
            extra["MA_TINH"], extra["MA_XA"] = host["MA_TINH"], host["MA_XA"]
            extra["DIA_CHI"] = host["DIA_CHI"]
            # De Phan 1 muc 1: MODIFY_DATE khac nhau. Dong nhan ban luon cu hon dong goc;
            # neu cham moc 2015-01-02 thi lui them i gio de cac dong van khac nhau.
            md = p["MODIFY_DATE"] - timedelta(days=days)
            if md < floor:
                md = floor - timedelta(hours=i + 1)
            extra["MODIFY_DATE"] = md
            extra["CREATED_DATE"] = _random_date(rng, datetime(2015, 1, 1) - timedelta(days=1),
                                                 extra["MODIFY_DATE"])
            group.append(extra)
            rows.append(extra)

        for r in group[1:]:                              # dong nhan ban luon cu hon dong goc
            degrade_older_row(rng, r)

        for r in group:
            r["_tags"].add("dup_household")
        if p["MA_CD"] in bad_set:
            newest = max(group, key=lambda r: (r["MODIFY_DATE"], r["CREATED_DATE"], r["ID"]))
            newest["TRANG_THAI_DUYET"] = 1
            newest["_tags"].add("dup_newest_invalid")
    return rows


def apply_business_status(rng, rows):
    """2-3% dong bi loc: nua TYPEID G*, nua TRANG_THAI_DUYET 1/3/4."""
    candidates = [r for r in rows if "dup_newest_invalid" not in r["_tags"]]
    picked = rng.sample(candidates, _n_at_least_one(config.FILTER_ROW_RATE, len(rows)))
    half = len(picked) // 2
    for r in picked[:half]:
        r["TYPEID"] = rng.choice(["GT", "GM", "GG", "GK"])
        r["_tags"].add("filter_typeid")
        if r["TYPEID"] == "GT":                      # THEM NGOAI DE (da duyet): giam tu -> da mat
            r["IS_ALIVE"] = "0"
    for r in picked[half:]:
        r["TRANG_THAI_DUYET"] = rng.choice([1, 3, 4])
        r["_tags"].add("filter_duyet")

    # De muc 2.1: dong hop le co the mang ma tang/thay doi (khong bat dau bang G)
    for r in rows:
        if r["TYPEID"] is None and rng.random() < config.TYPEID_VALID_RATE:
            r["TYPEID"] = rng.choice(config.TYPEID_VALID_CODES)
            r["_tags"].add("typeid_valid_code")
