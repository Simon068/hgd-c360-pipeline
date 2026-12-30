"""Script 2: đẩy biến động (INSERT / UPDATE / DELETE) vào bảng nguồn VSS.

Đề Phần 1 mục 1. Chạy sau khi pipeline đã lên, vd:
    python -m generator.delta                      # tất cả kịch bản, mặc định
    python -m generator.delta --new-persons 100000 --n 200
    python -m generator.delta --only update_to_removed,delete_person --n 50
    python -m generator.delta --batch 500 --sleep 2   # rải đều để xem lag CDC (Đề Phần 1 mục 3)
    python -m generator.delta --dry-run               # chỉ lập kế hoạch, không ghi DB

Mỗi lần chạy ghi file kết quả mong đợi data/delta_<thoi_gian>.csv
(kịch bản, MA_CD, ... , C360 mong đợi) để đối chiếu với C360 (Đề mục 5, Yêu cầu khi nghiệm thu).
Thư mục data/ đã nằm trong .gitignore.
"""
import argparse
import csv
import random
import re
import time
from datetime import datetime
from pathlib import Path

from faker import Faker

from generator import anomalies, catalogs, citizens, db
from generator.seed import person_types

TABLE = "VSS.VSS_HO_GD_NHANKHAU"
OUT_DIR = Path(__file__).resolve().parents[1] / "data"

# Cột đọc lên để chọn dòng đích (không đọc cả 111 cột)
PICK_COLS = ["MA_CD", "MA_HO_GD", "TYPEID", "TRANG_THAI_DUYET", "MODIFY_DATE",
             "CREATED_DATE", "ID", "SO_CCCD", "SO_CMTND", "MA_XA", "MA_XA_LH", "MA_XA_KS",
             "NGAY_SINH", "ROWID"]

# Mã xã không map được (cùng tập giá trị với anomalies.dirty_address kind="invalid"). Không có None:
# xã để trống thì C360 không gắn cờ XA_KHONG_MAP, không có cờ để gỡ.
BAD_XA = ("00000", "99999")

# Chỉ đọc một phần công dân của nguồn để chọn người cho các kịch bản: mỗi kịch bản cần n người, kịch bản
# hiếm nhất (đang chờ duyệt) gặp ở khoảng 0,4% công dân nên đọc n x 1000 người là dư. Nguồn nhỏ thì đọc hết.
MAU_MOI_KICH_BAN = 1000
MAU_TOI_THIEU = 100000

# Thứ tự chạy. Tên kịch bản = cột "kich_ban" trong file kết quả.
SCENARIOS = [
    "insert_new_batch",         # lô công dân mới
    "insert_new_household",     # công dân cũ thêm dòng ở hộ mới, MODIFY_DATE mới hơn
    "update_add_cccd",          # bổ sung CCCD 12 số
    "update_fix_xa",            # mã xã sai -> đúng
    "update_fix_ngay_sinh",     # ngày sinh sai -> đúng
    "update_to_removed",        # TRANG_THAI_DUYET -> 4 hoặc TYPEID -> 'GG'
    "update_approve",           # duyệt 1 -> 2
    "update_change_ma_cd",      # đổi MA_CD, lưu mã cũ vào MA_CD_OLD
    "delete_newest_household",  # xóa dòng hộ mới nhất của người nhiều hộ
    "delete_person",            # xóa toàn bộ dòng của 1 công dân
]

G_CODES = {"GT", "GM", "GG", "GK"}


# ---------- Đọc trạng thái nguồn ----------
def is_valid(r):
    """Bộ lọc nghiệp vụ của Đề Phần 2 mục 1 (dòng nào được lên C360)."""
    return (r["TYPEID"] or "ZZ").strip().upper() not in G_CODES and (r["TRANG_THAI_DUYET"] or 0) not in (1, 3, 4)


def is_bad_ngay_sinh(v, now):
    """Ngày sinh 8 số nhưng sai lịch / ngoài khoảng (cùng quy ước với verify_seed mục 6)."""
    if v is None or v < 10000000 or v % 100 == 0:
        return False                                  # NULL / rút gọn: không phải ca "sai"
    try:
        datetime.strptime(str(v), "%Y%m%d")
    except ValueError:
        return True
    return not 19000101 <= v <= int(now.strftime("%Y%m%d"))   # giả định khoảng hợp lý (Đề Phần 2 mục 3): 1900 đến hôm nay


def has_id12(r):
    """Có số định danh hợp lệ, cùng quy tắc với view chuẩn hóa sql/c360/05."""
    so = [re.sub(r"[\W_]", "", v or "") for v in (r["SO_CCCD"], r["SO_CMTND"])]
    return any(re.fullmatch(r"(?!000)[0-9]{3}[0-3][0-9]{8}", v) and len(set(v)) > 1 for v in so)


def load_state(conn, rng, n):
    """Đọc mẫu công dân (đủ mọi dòng của từng người), danh mục, tổng số dòng và số thứ tự mã kế tiếp."""
    with conn.cursor() as cur:
        # số thứ tự lấy trên cả bảng, không lấy trên mẫu
        cur.execute(f"""
            SELECT COUNT(*),
                   MAX(CASE WHEN MA_CD LIKE '01%'
                            THEN TO_NUMBER(SUBSTR(MA_CD, 3) DEFAULT 0 ON CONVERSION ERROR) END) + 1,
                   MAX(CASE WHEN MA_HO_GD LIKE 'HGD%'
                            THEN TO_NUMBER(SUBSTR(MA_HO_GD, 4) DEFAULT 0 ON CONVERSION ERROR) END) + 1
            FROM {TABLE}""")
        tong, next_cd, next_ho = cur.fetchone()
        so_phan = max(1, tong // max(n * MAU_MOI_KICH_BAN, MAU_TOI_THIEU))
        cur.execute(f"SELECT {', '.join(PICK_COLS)} FROM {TABLE} "
                    "WHERE ORA_HASH(MA_CD, :phan, :hat) = 0", phan=so_phan - 1, hat=rng.randrange(10**6))
        rows = [dict(zip(PICK_COLS, t)) for t in cur]
        cur.execute(f"SELECT {', '.join(catalogs.DBHC_COLUMNS)} FROM VSS.VSS_DM_DBHC")
        dbhc = cur.fetchall()
        cur.execute("SELECT ID, MA, TEN FROM VSS.VSS_DM_QUOC_TICH")
        quoc_tich = cur.fetchall()
        cur.execute(f"SELECT {', '.join(catalogs.DANTOC_COLUMNS)} FROM VSS.VSS_DM_DANTOC")
        dan_toc = cur.fetchall()
        # Mốc thời gian lấy từ DB (cùng đồng hồ với SYSDATE trong apply()),
        # không dùng giờ máy Python: lệch múi giờ sẽ làm dòng "mới hơn" thành cũ hơn.
        cur.execute("SELECT SYSDATE FROM dual")
        db_now = cur.fetchone()[0]
    return rows, dbhc, quoc_tich, dan_toc, db_now, tong, next_cd, next_ho


# ---------- Lập kế hoạch (không dùng DB) ----------
def plan(rng, rows, lookups, n):
    """Chọn dòng đích cho từng kịch bản UPDATE/DELETE. Mỗi công dân chỉ thuộc 1 kịch bản.

    Trả về list action: dict(kich_ban, loai, ma_cd, ma_ho_gd, set, mong_doi, ...).
    """
    by_cd = {}
    for r in rows:
        by_cd.setdefault(r["MA_CD"], []).append(r)
    singles = [g[0] for g in by_cd.values() if len(g) == 1]
    single_valid = [r for r in singles if is_valid(r)]
    used = set()

    def take(pool, k):
        pool = [r for r in pool if r["MA_CD"] not in used]
        chosen = rng.sample(pool, min(k, len(pool)))
        used.update(r["MA_CD"] for r in chosen)
        return chosen

    actions = []

    def add(kb, loai, r, set_=None, mong_doi="", **extra):
        actions.append(dict(kich_ban=kb, loai=loai, ma_cd=r["MA_CD"], ma_ho_gd=r["MA_HO_GD"], rowid=r["ROWID"],
                            set=set_ or {}, mong_doi=mong_doi, **extra))

    for r in take(single_valid, n):
        tinh, xa = rng.choice(lookups["current_xa"])
        add("insert_new_household", "insert_copy", r,
            {"MA_TINH": tinh, "MA_XA": xa, "ISCHU_HO": "1", "QH_CHU_HO": "01"},
            "C360 lay dia chi cua dong moi", new_ho=True)

    for r in take([x for x in single_valid if not has_id12(x)], n):
        cccd = f"0{rng.randint(1, 99):02d}{rng.randint(0, 3)}{rng.randint(0, 99):02d}{rng.randint(0, 999999):06d}"
        add("update_add_cccd", "update", r, {"SO_CCCD": cccd}, "go co KHONG_SO_DINH_DANH")

    # mã xã sai -> đúng (đồng thời sửa MA_TINH cho khớp xã)
    # Không lọc bỏ người có xã LH/KS cũng sai: giữ dữ liệu như thực tế,
    # chỉ ghi kỳ vọng đúng với từng người (cờ xã nhóm LH/KS vẫn còn nếu nhóm đó vẫn sai).
    bad_xa = [x for x in single_valid if x["MA_XA"] in BAD_XA]
    for r in take(bad_xa, n):
        tinh, xa = rng.choice(lookups["current_xa"])
        con_sai = [c for c in ("MA_XA_LH", "MA_XA_KS") if r[c] in BAD_XA]
        mong_doi = "go co XA_KHONG_MAP nhom thuong tru"
        if con_sai:
            mong_doi += f"; {'+'.join(con_sai)} van sai -> co xa nhom do van con"
        add("update_fix_xa", "update", r, {"MA_TINH": tinh, "MA_XA": xa}, mong_doi)

    for r in take([x for x in single_valid if is_bad_ngay_sinh(x["NGAY_SINH"], lookups["now"])], n):
        add("update_fix_ngay_sinh", "update", r, {"NGAY_SINH": citizens._birthday(rng)},
            "go co NGAY_SINH_LOI")

    for i, r in enumerate(take(single_valid, n)):
        set_ = {"TRANG_THAI_DUYET": 4} if i % 2 == 0 else {"TYPEID": "GG"}
        add("update_to_removed", "update", r, set_, "bien mat khoi C360")

    pending = [x for x in singles if x["TRANG_THAI_DUYET"] == 1
               and (x["TYPEID"] or "ZZ") not in G_CODES]
    for r in take(pending, n):
        add("update_approve", "update", r, {"TRANG_THAI_DUYET": 2}, "xuat hien tren C360")

    # đổi MA_CD, lưu mã cũ (mã mới gán lúc chạy, xem apply())
    for r in take(single_valid, n):
        add("update_change_ma_cd", "change_ma_cd", r, {}, "ma moi co, ma cu bien mat")

    multi = [g for g in by_cd.values()
             if sum(is_valid(x) for x in g) >= 2 and g[0]["MA_CD"] not in used]
    for g in rng.sample(multi, min(n, len(multi))):
        used.add(g[0]["MA_CD"])
        valid = sorted([x for x in g if is_valid(x)],
                       key=lambda x: (x["MODIFY_DATE"], x["CREATED_DATE"], x["ID"]), reverse=True)
        add("delete_newest_household", "delete", valid[0], {},
            "C360 lui ve dong ho cu", ma_ho_gd_con_lai=valid[1]["MA_HO_GD"])

    for r in take(single_valid, n):
        add("delete_person", "delete_all", r, {}, "bien mat khoi C360")

    return actions


def new_batch(rng, fake, n_persons, lookups, quoc_tich, start_cd, start_ho, now):
    """Lô công dân mới, dùng lại logic Script 1 (có cả dữ liệu bẩn, cả bị lọc).

    now: SYSDATE của DB (xem load_state), không dùng giờ máy Python.
    """
    people = citizens.make_people(rng, fake, n_persons, lookups, start_cd, start_ho)
    citizens.apply_business_status(rng, people)
    anomalies.dirty_all(rng, people, lookups, quoc_tich)
    for p in people:
        p["CREATED_DATE"] = p["MODIFY_DATE"] = now
    return people


# ---------- Ghi DB ----------
def _batches(items, size):
    for i in range(0, len(items), size):
        yield items[i:i + size]


def apply(conn, rng, actions, args, next_cd, next_ho):
    """Thực thi từng action, commit theo lô, nghỉ --sleep giây giữa các lô."""
    cols = citizens.PERSON_COLUMNS
    with conn.cursor() as cur:
        for chunk in _batches(actions, args.batch):
            for a in chunk:
                # ROWID đọc ở load_state: nguồn không có index theo MA_CD, tìm theo mã thì mỗi thao tác quét cả bảng.
                # Vẫn kèm mã để không sửa nhầm nếu dòng đã đổi.
                key = {"rid": a["rowid"], "cd": a["ma_cd"], "ho": a["ma_ho_gd"]}
                if a["loai"] == "update":
                    sets = ", ".join(f"{c} = :{c.lower()}" for c in a["set"])
                    cur.execute(f"UPDATE {TABLE} SET {sets}, MODIFY_DATE = SYSDATE "
                                f"WHERE ROWID = :rid AND MA_CD = :cd AND MA_HO_GD = :ho",
                                {**{c.lower(): v for c, v in a["set"].items()}, **key})
                elif a["loai"] == "change_ma_cd":
                    a["ma_cd_moi"] = f"01{next_cd:08d}"
                    next_cd += 1
                    cur.execute(f"UPDATE {TABLE} SET MA_CD_OLD = MA_CD, MA_CD = :moi, "
                                f"MODIFY_DATE = SYSDATE WHERE ROWID = :rid AND MA_CD = :cd AND MA_HO_GD = :ho",
                                {"moi": a["ma_cd_moi"], **key})
                elif a["loai"] == "insert_copy":
                    a["ma_ho_gd_moi"] = f"HGD{next_ho:09d}"
                    next_ho += 1
                    copy_cols = [c for c in cols if c not in ("MA_HO_GD", "ID", "MODIFY_DATE",
                                                              "CREATED_DATE", *a["set"])]
                    cur.execute(
                        f"INSERT INTO {TABLE} ({', '.join(copy_cols)}, MA_HO_GD, ID, "
                        f"CREATED_DATE, MODIFY_DATE, {', '.join(a['set'])}) "
                        f"SELECT {', '.join(copy_cols)}, :moi, :new_id, SYSDATE, SYSDATE, "
                        f"{', '.join(':' + c.lower() for c in a['set'])} "
                        f"FROM {TABLE} WHERE ROWID = :rid AND MA_CD = :cd AND MA_HO_GD = :ho",
                        {"moi": a["ma_ho_gd_moi"], "new_id": citizens._uuid(rng),
                         **{c.lower(): v for c, v in a["set"].items()}, **key})
                elif a["loai"] == "delete":
                    cur.execute(f"DELETE FROM {TABLE} WHERE ROWID = :rid AND MA_CD = :cd AND MA_HO_GD = :ho", key)
                elif a["loai"] == "delete_all":
                    # kịch bản này chỉ chọn người có đúng 1 dòng
                    cur.execute(f"DELETE FROM {TABLE} WHERE ROWID = :rid AND MA_CD = :cd AND MA_HO_GD = :ho", key)
                a["so_dong"] = cur.rowcount
            conn.commit()
            if args.sleep:
                time.sleep(args.sleep)


def insert_batch(conn, people, args):
    cols = citizens.PERSON_COLUMNS
    rows = [tuple(p[c] for c in cols) for p in people]
    with conn.cursor() as cur:
        for chunk in _batches(rows, args.batch):
            cur.setinputsizes(*person_types())
            cur.executemany(f"INSERT INTO {TABLE} ({', '.join(cols)}) "
                            f"VALUES ({', '.join(f':{i + 1}' for i in range(len(cols)))})", chunk)
            conn.commit()
            if args.sleep:
                time.sleep(args.sleep)


# ---------- Kiểm tra sau khi chạy ----------
def check(conn, actions):
    """Đọc lại nguồn, đếm số action có hiệu lực đúng theo từng kịch bản.

    Đọc 1 lần mọi dòng của các công dân liên quan rồi so ở Python: hỏi từng action thì mỗi câu quét cả bảng nguồn.
    """
    cot = sorted({"MA_CD", "MA_HO_GD", "MA_CD_OLD"} | {c for a in actions for c in a["set"]})
    ma = sorted({m for a in actions for m in (a["ma_cd"], a.get("ma_cd_moi")) if m})
    dong = {}
    with conn.cursor() as cur:
        kieu = conn.gettype("SYS.ODCIVARCHAR2LIST")
        for lo in _batches(ma, 30000):                # ODCIVARCHAR2LIST chứa tối đa 32767 phần tử
            cur.execute(f"SELECT {', '.join(cot)} FROM {TABLE} "
                        "WHERE MA_CD IN (SELECT COLUMN_VALUE FROM TABLE(:ds))", ds=kieu.newobject(lo))
            for t in cur:
                r = dict(zip(cot, t))
                dong.setdefault(r["MA_CD"], []).append(r)

    ok = {}
    for a in actions:
        cua = dong.get(a["ma_cd"], [])
        if a["loai"] == "delete_all":
            good = not cua
        elif a["loai"] == "delete":
            good = all(r["MA_HO_GD"] != a["ma_ho_gd"] for r in cua)
        elif a["loai"] == "change_ma_cd":
            good = sum(r["MA_CD_OLD"] == a["ma_cd"] for r in dong.get(a["ma_cd_moi"], [])) == 1
        elif a["loai"] == "insert_copy":
            good = sum(r["MA_HO_GD"] == a["ma_ho_gd_moi"] for r in cua) == 1
        else:
            good = sum(r["MA_HO_GD"] == a["ma_ho_gd"] and all(r[c] == v for c, v in a["set"].items())
                       for r in cua) == 1
        k = ok.setdefault(a["kich_ban"], [0, 0])
        k[0] += good
        k[1] += 1
    return ok


def write_manifest(actions, people, path):
    path.parent.mkdir(exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["kich_ban", "ma_cd", "ma_ho_gd", "ma_cd_moi", "ma_ho_gd_moi",
                    "ma_ho_gd_con_lai", "thay_doi", "c360_mong_doi"])
        for p in people:
            w.writerow(["insert_new_batch", p["MA_CD"], p["MA_HO_GD"], "", "", "", "",
                        "co tren C360" if is_valid(p) else "khong len C360 (bi loc)"])
        for a in actions:
            w.writerow([a["kich_ban"], a["ma_cd"], a["ma_ho_gd"], a.get("ma_cd_moi", ""),
                        a.get("ma_ho_gd_moi", ""), a.get("ma_ho_gd_con_lai", ""),
                        ";".join(f"{k}={v}" for k, v in a["set"].items()), a["mong_doi"]])


def parse_args():
    ap = argparse.ArgumentParser(description="Script 2 - day bien dong vao bang nguon VSS")
    ap.add_argument("--new-persons", type=int, default=50000, help="so cong dan moi them vao nguon (0 = khong them)")
    ap.add_argument("--n", type=int, default=100, help="so cong dan cho moi kich ban UPDATE/DELETE")
    ap.add_argument("--only", default="", help="chi chay cac kich ban nay, cach nhau dau phay")
    ap.add_argument("--batch", type=int, default=1000, help="so thao tac moi lan commit")
    ap.add_argument("--sleep", type=float, default=0, help="nghi giua cac lo (giay), de xem CDC tre va duoi kip")
    ap.add_argument("--seed", type=int, default=None, help="mac dinh: ngau nhien moi lan chay")
    ap.add_argument("--dry-run", action="store_true", help="chi lap ke hoach, khong ghi DB")
    return ap.parse_args()


def main():
    args = parse_args()
    only = set(args.only.split(",")) - {""} or set(SCENARIOS)
    unknown = only - set(SCENARIOS)
    if unknown:
        raise SystemExit(f"Kich ban khong ton tai: {unknown}")
    seed = args.seed if args.seed is not None else random.randrange(10**6)
    rng = random.Random(seed)
    fake = Faker("vi_VN")
    fake.seed_instance(seed)

    t0 = time.time()
    with db.connect("src") as conn:
        rows, dbhc, quoc_tich, dan_toc, db_now, tong, next_cd, next_ho = load_state(conn, rng, args.n)
        lookups = catalogs.address_lookups(dbhc, db_now)
        lookups.update(catalogs.dan_toc_lookup(dan_toc))
        actions = [a for a in plan(rng, rows, lookups, args.n) if a["kich_ban"] in only]
        people = []
        if "insert_new_batch" in only and args.new_persons > 0:
            people = new_batch(rng, fake, args.new_persons, lookups, quoc_tich, next_cd, next_ho,
                               db_now)
            next_cd += len(people)
            next_ho = max(int(p["MA_HO_GD"][3:]) for p in people) + 1
        print(f"Doc nguon: {len(rows)} / {tong} dong | seed={seed} | lap ke hoach: {time.time() - t0:.1f}s")

        if args.dry_run:
            print("--dry-run: khong ghi DB")
        else:
            t1 = time.time()
            if people:
                insert_batch(conn, people, args)
            apply(conn, rng, actions, args, next_cd, next_ho)
            print(f"Ghi Oracle: {time.time() - t1:.1f}s")
            result = check(conn, actions)

    counts = {}
    for a in actions:
        counts[a["kich_ban"]] = counts.get(a["kich_ban"], 0) + 1
    print("\nKich ban                     so cong dan   dung o nguon")
    if people:
        print(f"  {'insert_new_batch':<28}{len(people):>10}   (hop le: {sum(map(is_valid, people))})")
    for kb in SCENARIOS[1:]:
        if kb in counts:
            res = "" if args.dry_run else f"{result[kb][0]}/{result[kb][1]}"
            print(f"  {kb:<28}{counts[kb]:>10}   {res}")

    if not args.dry_run:
        path = OUT_DIR / f"delta_{datetime.now():%Y%m%d_%H%M%S}.csv"
        write_manifest(actions, people, path)
        print(f"\nFile ket qua mong doi: {path}")


if __name__ == "__main__":
    main()
