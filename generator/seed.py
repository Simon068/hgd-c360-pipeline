"""Script 1: sinh dữ liệu ban đầu cho 4 bảng nguồn VSS.

Chạy từ thư mục gốc repo:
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
    ap.add_argument("--chunk", type=int, default=config.SEED_CHUNK, help="so cong dan sinh va ghi moi khuc")
    return ap.parse_args()


def dbhc_types():
    """Kiểu bind danh mục địa bàn: dòng đầu CSV có IS_LT / NGAY_HIEU_LUC rỗng."""
    return [oracledb.DB_TYPE_NUMBER if c in catalogs.DBHC_NUMBER_COLS
            else oracledb.DB_TYPE_TIMESTAMP if c in catalogs.DBHC_DATE_COLS
            else None for c in catalogs.DBHC_COLUMNS]


def person_types():
    """Kiểu bind cho từng cột, tránh lỗi khi dòng đầu tiên có giá trị NULL."""
    return [oracledb.DB_TYPE_NUMBER if c in NUMBER_COLS
            else oracledb.DB_TYPE_DATE if c in DATE_COLS
            else None for c in citizens.PERSON_COLUMNS]


def load_catalogs(now):
    """Đọc 3 danh mục và bảng tra cứu địa chỉ, dân tộc.

    now: SYSDATE của DB, mốc xét danh mục đang hiệu lực (cùng mốc với view 01).
    """
    dbhc = catalogs.load_dbhc(now)
    dan_toc = catalogs.load_dan_toc()
    quoc_tich = catalogs.load_quoc_tich()
    lookups = catalogs.address_lookups(dbhc, now)
    lookups.update(catalogs.dan_toc_lookup(dan_toc))
    return {"dbhc": dbhc, "dan_toc": dan_toc, "quoc_tich": quoc_tich, "lookups": lookups}


def generate_chunks(args, data):
    """Sinh nhân khẩu theo từng khúc công dân, mỗi lần trả về danh sách dòng của 1 khúc.

    Khúc sau đánh số MA_CD, MA_HO_GD nối tiếp khúc trước nên không trùng nhau. Mọi quan hệ giữa các dòng
    (chung hộ, nhiều hộ, trùng CCCD) nằm gọn trong 1 khúc.
    """
    config.check_distributions()
    rng = random.Random(args.seed)
    fake = Faker("vi_VN")
    fake.seed_instance(args.seed)

    start_ho = 1
    for start in range(0, args.persons, args.chunk):
        persons = citizens.make_people(rng, fake, min(args.chunk, args.persons - start), data["lookups"],
                                       start + 1, start_ho)
        start_ho = int(persons[-1]["MA_HO_GD"][3:]) + 1
        rows = citizens.duplicate_households(rng, persons, data["lookups"])
        citizens.apply_business_status(rng, rows)
        anomalies.dirty_all(rng, rows, data["lookups"], data["quoc_tich"])
        anomalies.dup_so_dinh_danh(rng, rows)
        yield rows


def print_summary(data, n_rows, n_ma_cd, tags):
    print(f"\nDanh muc: DBHC={len(data['dbhc'])}, DAN_TOC={len(data['dan_toc'])}, "
          f"QUOC_TICH={len(data['quoc_tich'])}")
    print(f"Nhan khau: {n_rows} dong, {n_ma_cd} MA_CD")
    print("\nSo dong theo tung ca:")
    for tag, n in sorted(tags.items()):
        print(f"  {tag:<28} {n:>8}  ({n / n_rows:.1%})")


def main():
    args = parse_args()
    with db.connect("src") as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT SYSDATE FROM dual")
            now = cur.fetchone()[0]
        data = load_catalogs(now)

        db.truncate(conn, config.SOURCE_TABLES)
        db.insert_rows(conn, "VSS.VSS_DM_DBHC", catalogs.DBHC_COLUMNS, data["dbhc"], args.batch,
                       types=dbhc_types())
        db.insert_rows(conn, "VSS.VSS_DM_DANTOC", catalogs.DANTOC_COLUMNS, data["dan_toc"], args.batch)
        db.insert_rows(conn, "VSS.VSS_DM_QUOC_TICH", catalogs.QUOC_TICH_COLUMNS, data["quoc_tich"], args.batch)

        t_sinh = t_ghi = 0.0
        n_rows = n_ma_cd = 0
        tags = Counter()
        t0 = time.time()
        for rows in generate_chunks(args, data):
            t1 = time.time()
            for start in range(0, len(rows), args.batch):
                lo = [tuple(r[c] for c in citizens.PERSON_COLUMNS) for r in rows[start:start + args.batch]]
                db.insert_rows(conn, "VSS.VSS_HO_GD_NHANKHAU", citizens.PERSON_COLUMNS, lo,
                               args.batch, types=person_types())
            t2 = time.time()
            t_sinh, t_ghi = t_sinh + t1 - t0, t_ghi + t2 - t1
            n_rows += len(rows)
            n_ma_cd += len({r["MA_CD"] for r in rows})
            tags.update(t for r in rows for t in r["_tags"])
            print(f"  da ghi {n_rows} dong / {n_ma_cd} cong dan", flush=True)
            t0 = time.time()
        counts = {t: db.count_rows(conn, t) for t in config.SOURCE_TABLES}
    print(f"Sinh du lieu: {t_sinh:.1f}s | Ghi Oracle: {t_ghi:.1f}s")
    for t, n in counts.items():
        print(f"  {t:<26} {n:>8} dong")
    print_summary(data, n_rows, n_ma_cd, tags)


if __name__ == "__main__":
    main()
