"""Script 1 - sinh du lieu ban dau cho 4 bang nguon VSS.

Chay tu thu muc goc repo:
    python -m generator.seed --persons 50000 --seed 42
"""
import argparse
import random
import time
from collections import Counter

import oracledb
from faker import Faker

from generator import anomalies, catalogs, citizens, config, db

NUMBER_COLS = {"NGAY_SINH", "DM_DAN_TOC_ID", "TRANG_THAI_DUYET"}
DATE_COLS = {"CREATED_DATE", "MODIFY_DATE"}


def parse_args():
    ap = argparse.ArgumentParser(description="Sinh du lieu gia lap cho schema VSS")
    ap.add_argument("--persons", type=int, default=config.DEFAULT_PERSONS)
    ap.add_argument("--seed", type=int, default=config.DEFAULT_SEED)
    ap.add_argument("--batch", type=int, default=config.DEFAULT_BATCH)
    return ap.parse_args()


def dbhc_types():
    """Kieu bind danh muc dia ban: dong dau CSV co IS_LT / NGAY_HIEU_LUC rong."""
    return [oracledb.DB_TYPE_NUMBER if c in catalogs.DBHC_NUMBER_COLS
            else oracledb.DB_TYPE_TIMESTAMP if c in catalogs.DBHC_DATE_COLS
            else None for c in catalogs.DBHC_COLUMNS]


def person_types():
    """Kieu bind cho tung cot, tranh loi khi dong dau tien co gia tri NULL."""
    return [oracledb.DB_TYPE_NUMBER if c in NUMBER_COLS
            else oracledb.DB_TYPE_DATE if c in DATE_COLS
            else None for c in citizens.PERSON_COLUMNS]


def generate(args, now):
    """Sinh toan bo du lieu trong bo nho. Tra ve dict cac bang.

    now: SYSDATE cua DB, moc xet danh muc dang hieu luc (cung moc voi view 01).
    """
    config.check_distributions()
    rng = random.Random(args.seed)
    fake = Faker("vi_VN")
    fake.seed_instance(args.seed)

    dbhc = catalogs.load_dbhc(now)
    dan_toc = catalogs.load_dan_toc()
    quoc_tich = catalogs.load_quoc_tich()
    lookups = catalogs.address_lookups(dbhc, now)
    lookups.update(catalogs.dan_toc_lookup(dan_toc))

    persons = citizens.make_people(rng, fake, args.persons, lookups)
    rows = citizens.duplicate_households(rng, persons, lookups)
    citizens.apply_business_status(rng, rows)
    anomalies.dirty_all(rng, rows, lookups, quoc_tich)
    anomalies.dup_so_dinh_danh(rng, rows)
    return {"dbhc": dbhc, "dan_toc": dan_toc, "quoc_tich": quoc_tich, "rows": rows}


def print_summary(data):
    rows = data["rows"]
    print(f"\nDanh muc: DBHC={len(data['dbhc'])}, DAN_TOC={len(data['dan_toc'])}, "
          f"QUOC_TICH={len(data['quoc_tich'])}")
    print(f"Nhan khau: {len(rows)} dong, {len({r['MA_CD'] for r in rows})} MA_CD")
    tags = Counter(t for r in rows for t in r["_tags"])
    print("\nSo dong theo tung ca:")
    for tag, n in sorted(tags.items()):
        print(f"  {tag:<28} {n:>8}  ({n / len(rows):.1%})")


def main():
    args = parse_args()
    with db.connect("src") as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT SYSDATE FROM dual")
            now = cur.fetchone()[0]
        t0 = time.time()
        data = generate(args, now)
        t1 = time.time()
        print(f"Sinh du lieu: {t1 - t0:.1f}s")

        person_rows = [tuple(r[c] for c in citizens.PERSON_COLUMNS) for r in data["rows"]]
        db.truncate(conn, config.SOURCE_TABLES)
        db.insert_rows(conn, "VSS.VSS_DM_DBHC", catalogs.DBHC_COLUMNS, data["dbhc"], args.batch,
                       types=dbhc_types())
        db.insert_rows(conn, "VSS.VSS_DM_DANTOC", catalogs.DANTOC_COLUMNS, data["dan_toc"], args.batch)
        db.insert_rows(conn, "VSS.VSS_DM_QUOC_TICH", catalogs.QUOC_TICH_COLUMNS, data["quoc_tich"], args.batch)
        db.insert_rows(conn, "VSS.VSS_HO_GD_NHANKHAU", citizens.PERSON_COLUMNS, person_rows,
                       args.batch, types=person_types())
        counts = {t: db.count_rows(conn, t) for t in config.SOURCE_TABLES}
    print(f"Ghi Oracle: {time.time() - t1:.1f}s")
    for t, n in counts.items():
        print(f"  {t:<26} {n:>8} dong")
    print_summary(data)


if __name__ == "__main__":
    main()