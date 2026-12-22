"""Script 2 - day bien dong (INSERT / UPDATE / DELETE) vao bang nguon VSS.

De Phan 1 muc 1. Chay SAU khi pipeline da len, vd:
    python -m generator.delta                      # tat ca kich ban, mac dinh
    python -m generator.delta --new-persons 100000 --n 200
    python -m generator.delta --only update_to_removed,delete_person --n 50
    python -m generator.delta --batch 500 --sleep 2   # rai deu de xem lag CDC (De Phan 1 muc 3)
    python -m generator.delta --dry-run               # chi lap ke hoach, khong ghi DB

Moi lan chay ghi file ket qua mong doi data/delta_<thoi_gian>.csv
(kich ban, MA_CD, ... , C360 mong doi) de tuan 2 doi chieu voi C360 (De muc 5, Yeu cau khi nghiem thu).
Thu muc data/ da nam trong .gitignore.
"""
import argparse
import csv
import random
import time
from datetime import datetime
from pathlib import Path

from faker import Faker

from generator import anomalies, catalogs, citizens, db
from generator.seed import person_types

TABLE = "VSS.VSS_HO_GD_NHANKHAU"
OUT_DIR = Path(__file__).resolve().parents[1] / "data"

# Cot doc len de chon dong dich (khong doc ca 111 cot)
PICK_COLS = ["MA_CD", "MA_HO_GD", "TYPEID", "TRANG_THAI_DUYET", "MODIFY_DATE",
             "CREATED_DATE", "ID", "SO_CCCD", "SO_CMTND", "MA_XA", "MA_XA_LH", "MA_XA_KS",
             "NGAY_SINH"]

# Ma xa khong map duoc (cung tap gia tri voi anomalies.dirty_address kind="invalid")
BAD_XA = (None, "00000", "99999")

# Thu tu chay. Ten kich ban = cot "kich_ban" trong file ket qua.
SCENARIOS = [
    "insert_new_batch",         # lo cong dan moi
    "insert_new_household",     # cong dan cu them dong o ho moi, MODIFY_DATE moi hon
    "update_add_cccd",          # bo sung CCCD 12 so
    "update_fix_xa",            # ma xa sai -> dung
    "update_fix_ngay_sinh",     # ngay sinh sai -> dung
    "update_to_removed",        # TRANG_THAI_DUYET -> 4 hoac TYPEID -> 'GG'
    "update_approve",           # duyet 1 -> 2
    "update_change_ma_cd",      # doi MA_CD, luu ma cu vao MA_CD_OLD
    "delete_newest_household",  # xoa dong ho moi nhat cua nguoi nhieu ho
    "delete_person",            # xoa toan bo dong cua 1 cong dan
]

G_CODES = {"GT", "GM", "GG", "GK"}


# ---------- Doc trang thai nguon ----------
def is_valid(r):
    """Bo loc nghiep vu cua De Phan 2 muc 1 (dong nao duoc len C360)."""
    return (r["TYPEID"] or "ZZ") not in G_CODES and (r["TRANG_THAI_DUYET"] or 0) not in (1, 3, 4)


def is_bad_ngay_sinh(v):
    """Ngay sinh 8 so nhung sai lich / ngoai khoang (cung quy uoc voi verify_seed muc 6)."""
    if v is None or v < 10000000 or v % 100 == 0:
        return False                                  # NULL / rut gon: khong phai ca "sai"
    try:
        datetime.strptime(str(v), "%Y%m%d")
    except ValueError:
        return True
    return not 19000101 <= v <= 20261231          # QA #1: 1900-2026


def has_id12(r):
    return any(v and len(v) == 12 and v.isdigit() for v in (r["SO_CCCD"], r["SO_CMTND"]))


def load_state(conn):
    with conn.cursor() as cur:
        cur.execute(f"SELECT {', '.join(PICK_COLS)} FROM {TABLE}")
        rows = [dict(zip(PICK_COLS, t)) for t in cur]
        cur.execute(f"SELECT {', '.join(catalogs.DBHC_COLUMNS)} FROM VSS.VSS_DM_DBHC")
        dbhc = cur.fetchall()
        cur.execute("SELECT ID, MA, TEN FROM VSS.VSS_DM_QUOC_TICH")
        quoc_tich = cur.fetchall()
        cur.execute(f"SELECT {', '.join(catalogs.DANTOC_COLUMNS)} FROM VSS.VSS_DM_DANTOC")
        dan_toc = cur.fetchall()
        # Moc thoi gian lay tu DB (cung dong ho voi SYSDATE trong apply()),
        # khong dung gio may Python: lech mui gio se lam dong "moi hon" thanh cu hon.
        cur.execute("SELECT SYSDATE FROM dual")
        db_now = cur.fetchone()[0]
    return rows, dbhc, quoc_tich, dan_toc, db_now


def next_numbers(rows):
    """So thu tu MA_CD / MA_HO_GD tiep theo (ma '01xxxxxxxx', 'HGDxxxxxxxxx')."""
    cd = max(int(r["MA_CD"][2:]) for r in rows if r["MA_CD"].startswith("01")) + 1
    ho = max(int(r["MA_HO_GD"][3:]) for r in rows if r["MA_HO_GD"].startswith("HGD")) + 1
    return cd, ho


# ---------- Lap ke hoach (khong dung DB, test duoc rieng) ----------
def plan(rng, rows, lookups, n):
    """Chon dong dich cho tung kich ban UPDATE/DELETE. Moi cong dan chi dung o 1 kich ban.

    Tra ve list action: dict(kich_ban, loai, ma_cd, ma_ho_gd, set, mong_doi, ...).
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
        actions.append(dict(kich_ban=kb, loai=loai, ma_cd=r["MA_CD"], ma_ho_gd=r["MA_HO_GD"],
                            set=set_ or {}, mong_doi=mong_doi, **extra))

    # cong dan cu phat sinh dong o ho moi (MA_HO_GD moi, MODIFY_DATE moi hon)
    for r in take(single_valid, n):
        tinh, xa = rng.choice(lookups["current_xa"])
        add("insert_new_household", "insert_copy", r,
            {"MA_TINH": tinh, "MA_XA": xa, "ISCHU_HO": "1", "QH_CHU_HO": "01"},
            "C360 lay dia chi cua dong moi", new_ho=True)

    # bo sung CCCD 12 so cho nguoi chua co so 12 so
    for r in take([x for x in single_valid if not has_id12(x)], n):
        cccd = f"0{rng.randint(1, 99):02d}{rng.randint(0, 3)}{rng.randint(0, 99):02d}{rng.randint(0, 999999):06d}"
        add("update_add_cccd", "update", r, {"SO_CCCD": cccd}, "go co KHONG_SO_DINH_DANH")

    # ma xa sai -> dung (dong thoi sua MA_TINH cho khop xa)
    # Khong loc bo nguoi co xa LH/KS cung sai: giu du lieu nhu thuc te,
    # chi ghi ky vong dung voi tung nguoi (co xa nhom LH/KS van con neu nhom do van sai).
    bad_xa = [x for x in single_valid if x["MA_XA"] in BAD_XA]
    for r in take(bad_xa, n):
        tinh, xa = rng.choice(lookups["current_xa"])
        con_sai = [c for c in ("MA_XA_LH", "MA_XA_KS") if r[c] in BAD_XA]
        mong_doi = "go co XA_KHONG_MAP nhom thuong tru"
        if con_sai:
            mong_doi += f"; {'+'.join(con_sai)} van sai -> co xa nhom do van con"
        add("update_fix_xa", "update", r, {"MA_TINH": tinh, "MA_XA": xa}, mong_doi)

    # ngay sinh sai -> dung
    for r in take([x for x in single_valid if is_bad_ngay_sinh(x["NGAY_SINH"])], n):
        add("update_fix_ngay_sinh", "update", r, {"NGAY_SINH": citizens._birthday(rng)},
            "go co NGAY_SINH_LOI")

    # chuyen sang trang thai bi loai -> bien mat khoi C360
    for i, r in enumerate(take(single_valid, n)):
        set_ = {"TRANG_THAI_DUYET": 4} if i % 2 == 0 else {"TYPEID": "GG"}
        add("update_to_removed", "update", r, set_, "bien mat khoi C360")

    # duyet 1 -> 2 -> xuat hien tren C360
    pending = [x for x in singles if x["TRANG_THAI_DUYET"] == 1
               and (x["TYPEID"] or "ZZ") not in G_CODES]
    for r in take(pending, n):
        add("update_approve", "update", r, {"TRANG_THAI_DUYET": 2}, "xuat hien tren C360")

    # doi MA_CD, luu ma cu (ma moi gan luc chay, xem apply())
    for r in take(single_valid, n):
        add("update_change_ma_cd", "change_ma_cd", r, {}, "ma moi co, ma cu bien mat")

    # xoa dong ho moi nhat cua nguoi co >= 2 dong hop le
    multi = [g for g in by_cd.values()
             if sum(is_valid(x) for x in g) >= 2 and g[0]["MA_CD"] not in used]
    for g in rng.sample(multi, min(n, len(multi))):
        used.add(g[0]["MA_CD"])
        valid = sorted([x for x in g if is_valid(x)],
                       key=lambda x: (x["MODIFY_DATE"], x["CREATED_DATE"], x["ID"]), reverse=True)
        add("delete_newest_household", "delete", valid[0], {},
            "C360 lui ve dong ho cu", ma_ho_gd_con_lai=valid[1]["MA_HO_GD"])

    # xoa toan bo dong cua 1 cong dan
    for r in take(single_valid, n):
        add("delete_person", "delete_all", r, {}, "bien mat khoi C360")

    return actions


def new_batch(rng, fake, n_persons, lookups, quoc_tich, start_cd, start_ho, now):
    """lo cong dan moi, dung lai logic Script 1 (co ca du lieu ban, ca bi loc).

    now: SYSDATE cua DB (xem load_state), khong dung gio may Python.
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
    """Thuc thi tung action, commit theo lo, nghi --sleep giay giua cac lo."""
    cols = citizens.PERSON_COLUMNS
    with conn.cursor() as cur:
        for chunk in _batches(actions, args.batch):
            for a in chunk:
                key = {"cd": a["ma_cd"], "ho": a["ma_ho_gd"]}
                if a["loai"] == "update":
                    sets = ", ".join(f"{c} = :{c.lower()}" for c in a["set"])
                    cur.execute(f"UPDATE {TABLE} SET {sets}, MODIFY_DATE = SYSDATE "
                                f"WHERE MA_CD = :cd AND MA_HO_GD = :ho",
                                {**{c.lower(): v for c, v in a["set"].items()}, **key})
                elif a["loai"] == "change_ma_cd":
                    a["ma_cd_moi"] = f"01{next_cd:08d}"
                    next_cd += 1
                    cur.execute(f"UPDATE {TABLE} SET MA_CD_OLD = MA_CD, MA_CD = :moi, "
                                f"MODIFY_DATE = SYSDATE WHERE MA_CD = :cd AND MA_HO_GD = :ho",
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
                        f"FROM {TABLE} WHERE MA_CD = :cd AND MA_HO_GD = :ho",
                        {"moi": a["ma_ho_gd_moi"], "new_id": citizens._uuid(rng),
                         **{c.lower(): v for c, v in a["set"].items()}, **key})
                elif a["loai"] == "delete":
                    cur.execute(f"DELETE FROM {TABLE} WHERE MA_CD = :cd AND MA_HO_GD = :ho", key)
                elif a["loai"] == "delete_all":
                    cur.execute(f"DELETE FROM {TABLE} WHERE MA_CD = :cd", {"cd": a["ma_cd"]})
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


# ---------- Kiem tra sau khi chay ----------
def check(conn, actions):
    """Doc lai nguon, dem so action co hieu luc dung theo tung kich ban."""
    ok = {}
    with conn.cursor() as cur:
        for a in actions:
            if a["loai"] == "delete_all":
                cur.execute(f"SELECT COUNT(*) FROM {TABLE} WHERE MA_CD = :1", [a["ma_cd"]])
                good = cur.fetchone()[0] == 0
            elif a["loai"] == "delete":
                cur.execute(f"SELECT COUNT(*) FROM {TABLE} WHERE MA_CD = :1 AND MA_HO_GD = :2",
                            [a["ma_cd"], a["ma_ho_gd"]])
                good = cur.fetchone()[0] == 0
            elif a["loai"] == "change_ma_cd":
                cur.execute(f"SELECT COUNT(*) FROM {TABLE} WHERE MA_CD = :1 AND MA_CD_OLD = :2",
                            [a["ma_cd_moi"], a["ma_cd"]])
                good = cur.fetchone()[0] == 1
            elif a["loai"] == "insert_copy":
                cur.execute(f"SELECT COUNT(*) FROM {TABLE} WHERE MA_CD = :1 AND MA_HO_GD = :2",
                            [a["ma_cd"], a["ma_ho_gd_moi"]])
                good = cur.fetchone()[0] == 1
            else:
                conds = " AND ".join(f"{c} = :{i + 3}" for i, c in enumerate(a["set"]))
                cur.execute(f"SELECT COUNT(*) FROM {TABLE} WHERE MA_CD = :1 AND MA_HO_GD = :2 "
                            f"AND {conds}", [a["ma_cd"], a["ma_ho_gd"], *a["set"].values()])
                good = cur.fetchone()[0] == 1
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
        rows, dbhc, quoc_tich, dan_toc, db_now = load_state(conn)
        lookups = catalogs.address_lookups(dbhc, db_now)
        lookups.update(catalogs.dan_toc_lookup(dan_toc))
        next_cd, next_ho = next_numbers(rows)
        actions = [a for a in plan(rng, rows, lookups, args.n) if a["kich_ban"] in only]
        people = []
        if "insert_new_batch" in only and args.new_persons > 0:
            people = new_batch(rng, fake, args.new_persons, lookups, quoc_tich, next_cd, next_ho,
                               db_now)
            next_cd += len(people)
            next_ho = max(int(p["MA_HO_GD"][3:]) for p in people) + 1
        print(f"Doc nguon: {len(rows)} dong | seed={seed} | lap ke hoach: {time.time() - t0:.1f}s")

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
