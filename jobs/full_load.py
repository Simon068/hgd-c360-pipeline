"""Job Full Load: dong bo 4 bang nguon VSS -> bang Mirror DHUB (De Phan 1 muc 2).

Chay tu thu muc goc repo (can Java 17 + jars/ojdbc11.jar):
    python -m jobs.full_load
    python -m jobs.full_load --num-partitions 8 --fetchsize 10000 --batchsize 10000
    python -m jobs.full_load --tables VSS_DM_DBHC,VSS_DM_DANTOC     # chi nap mot so bang

Cac buoc (xem docs/Basic_and_Detail_Design.md, Buoc 3):
  1. Lay SCN hien tai cua nguon (X); moi lan doc deu "AS OF SCN X" -> cac luong doc song song
     cung thay 1 ban chup (De Phan 1 muc 3). Thu tu van hanh: tao Debezium Source TRUOC (doc tu SCN S),
     chay job nay SAU (X >= S), tao Sink cuoi cung -> thay doi trong [S, X] duoc phat lai
     bang upsert/delete theo khoa nen khong mat, khong trung (docs, Buoc 4). --min-scn S: chup tai
     max(X, S), vi TIMESTAMP_TO_SCN chi cho SCN xap xi.
  2. Tat trigger ghi Queue cua bang Mirror chinh (neu da tao): sau Full Load luon chay C360_FULL_LOAD (nap lai ca
     C360) nen khong can dua tung dong vao Queue; Sink phai dang dung (docs, Buoc 4 va Buoc 5).
  3. Xoa Unique Index cua bang Mirror chinh, TRUNCATE cac bang Mirror (chay lai khong nhan doi).
  4. Doc JDBC song song theo MA_CD, ghi thang sang Mirror, khong .cache()/.repartition().
  5. Tao lai Unique Index (MA_CD, MA_HO_GD) sau khi nap, bat lai trigger (ca khi loi giua chung).
  6. Dem so dong nguon (AS OF SCN) va Mirror, lech thi thoat ma loi 1.
"""
import argparse
import os
import sys
import time
from pathlib import Path

from pyspark.sql import SparkSession

from generator import db

ROOT = Path(__file__).resolve().parents[1]
JAR = ROOT / "jars" / "ojdbc11.jar"

# (bang nguon, bang Mirror, cot chia luong doc song song hoac None neu bang nho)
TABLES = [
    ("VSS.VSS_DM_DBHC", "DHUB.MIR_VSS_DM_DBHC", None),
    ("VSS.VSS_DM_DANTOC", "DHUB.MIR_VSS_DM_DANTOC", None),
    ("VSS.VSS_DM_QUOC_TICH", "DHUB.MIR_VSS_DM_QUOC_TICH", None),
    ("VSS.VSS_HO_GD_NHANKHAU", "DHUB.MIR_VSS_HO_GD_NHANKHAU", "MA_CD"),
]
MAIN_MIRROR = "MIR_VSS_HO_GD_NHANKHAU"
MAIN_INDEX = "UX_MIR_NHANKHAU_CD_HO"
QUEUE_TRIGGER = "TRG_MIR_NHANKHAU_QUEUE"


def parse_args():
    ap = argparse.ArgumentParser(description="Full Load nguon VSS -> Mirror DHUB")
    ap.add_argument("--num-partitions", type=int, default=8,
                    help="so luong doc song song bang chinh = so ket noi dong thoi vao nguon")
    ap.add_argument("--fetchsize", type=int, default=10000, help="so dong moi lan fetch JDBC")
    ap.add_argument("--batchsize", type=int, default=10000, help="so dong moi lan ghi JDBC")
    ap.add_argument("--tables", default="", help="chi nap cac bang nay (ten khong schema), cach dau phay")
    ap.add_argument("--min-scn", type=int, default=0, help="SCN S cua Debezium Source: chup tai max(X, S)")
    return ap.parse_args()


def jdbc_url():
    return "jdbc:oracle:thin:@//" + os.environ["ORACLE_DSN"].lstrip("/")


def jdbc_props(role, **extra):
    prefix = {"src": "SRC", "dst": "DST"}[role]
    return {"user": os.environ[f"{prefix}_USER"], "password": os.environ[f"{prefix}_PASSWORD"],
            "driver": "oracle.jdbc.OracleDriver", **{k: str(v) for k, v in extra.items()}}


def current_scn(conn):
    with conn.cursor() as cur:
        cur.execute("SELECT TIMESTAMP_TO_SCN(SYSTIMESTAMP) FROM dual")
        return cur.fetchone()[0]


def custom_schema(conn, table):
    """cot NUMBER khong precision/scale.

    Spark mac dinh doc thanh DECIMAL(38,10): chi con 28 chu so phan nguyen, gia tri lon hon bi tran.
    Cac cot nay o nguon la so nguyen ma hoa (ngay YYYYMMDD, co trang thai) -> doc thanh DECIMAL(38,0).
    Lay danh sach tu tu dien du lieu, khong viet cung ten cot.
    """
    owner, name = table.split(".")
    with conn.cursor() as cur:
        cur.execute("SELECT column_name FROM all_tab_columns WHERE owner = :1 AND table_name = :2 "
                    "AND data_type = 'NUMBER' AND data_precision IS NULL AND data_scale IS NULL "
                    "ORDER BY column_id", [owner, name])
        cols = [r[0] for r in cur]
    return ", ".join(f"{c} DECIMAL(38,0)" for c in cols)


def ma_cd_predicates(n):
    """chia viec doc bang chinh thanh n dieu kien WHERE tren cot chuoi MA_CD.

    Spark mo 1 ket noi cho moi dieu kien, chay toi da n truy van dong thoi vao nguon.
    Yeu cau: cac dieu kien phai roi nhau va phu kin moi dong (ke ca MA_CD bat ky ky tu nao),
    neu khong se mat hoac trung dong.

    Chon ORA_HASH(MA_CD, n-1) = i, i = 0..n-1:
      * ORA_HASH tra ve dung 1 gia tri trong 0..n-1 cho moi MA_CD -> roi nhau, phu kin
        (MA_CD NOT NULL, De muc 2.1, nen khong can dieu kien rieng cho NULL)
      * Bam deu tren moi ky tu -> cac luong can bang, ke ca khi moi MA_CD cung tien to '01'
      * Khong can truy van them de tinh moc nhu cach chia theo khoang gia tri
    Nguon khong co index tren MA_CD nen moi dieu kien la 1 lan quet toan bang:
    n luong = n lan quet dong thoi -> giu n vua phai (--num-partitions).
    """
    return [f"ORA_HASH(MA_CD, {n - 1}) = {i}" for i in range(n)]


def prepare_mirror(conn, targets):
    """Xoa Unique Index bang chinh (neu co) roi TRUNCATE cac bang Mirror se nap."""
    with conn.cursor() as cur:
        if any(t.endswith(MAIN_MIRROR) for t in targets):
            cur.execute("SELECT COUNT(*) FROM user_indexes WHERE index_name = :1", [MAIN_INDEX])
            if cur.fetchone()[0]:
                cur.execute(f"DROP INDEX {MAIN_INDEX}")
        for t in targets:
            cur.execute(f"TRUNCATE TABLE {t}")


def queue_trigger_exists(conn):
    with conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM user_triggers WHERE trigger_name = :1", [QUEUE_TRIGGER])
        return cur.fetchone()[0] > 0


def set_queue_trigger(conn, on):
    with conn.cursor() as cur:
        cur.execute(f"ALTER TRIGGER {QUEUE_TRIGGER} {'ENABLE' if on else 'DISABLE'}")


def create_main_index(conn):
    with conn.cursor() as cur:
        cur.execute(f"CREATE UNIQUE INDEX {MAIN_INDEX} ON {MAIN_MIRROR} (MA_CD, MA_HO_GD)")


def load_table(spark, src_conn, source, target, split_col, scn, args):
    props = jdbc_props("src", fetchsize=args.fetchsize)
    schema = custom_schema(src_conn, source)
    if schema:
        props["customSchema"] = schema
    snapshot = f"(SELECT * FROM {source} AS OF SCN {scn}) t"
    predicates = ma_cd_predicates(args.num_partitions) if split_col else None
    df = spark.read.jdbc(jdbc_url(), snapshot, predicates=predicates, properties=props)
    df.write.jdbc(jdbc_url(), target, mode="append",
                  properties=jdbc_props("dst", batchsize=args.batchsize,
                                        isolationLevel="READ_COMMITTED"))


def count_check(src_conn, dst_conn, pairs, scn):
    """so dong nguon (tai SCN da nap) va Mirror. Tra ve True neu khop het."""
    ok = True
    print(f"\n{'Bang nguon':<26}{'Nguon':>10}{'Mirror':>10}  Ket qua")
    for source, target, _ in pairs:
        with src_conn.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM {source} AS OF SCN {scn}")
            n_src = cur.fetchone()[0]
        n_dst = db.count_rows(dst_conn, target)
        ok &= n_src == n_dst
        print(f"{source:<26}{n_src:>10}{n_dst:>10}  {'KHOP' if n_src == n_dst else 'LECH'}")
    return ok


def main():
    args = parse_args()
    only = {t.strip().upper() for t in args.tables.split(",") if t.strip()}
    pairs = [p for p in TABLES if not only or p[0].split(".")[1] in only]
    if not JAR.exists():
        raise SystemExit(f"Khong thay driver JDBC: {JAR}")

    spark = (SparkSession.builder.appName("full_load_vss_mirror")
             .master(f"local[{args.num_partitions}]")
             # Dua driver vao classpath luc khoi dong JVM (local mode). Khong dung spark.jars:
             # tren Windows no goi Hadoop FileSystem va doi HADOOP_HOME/winutils.exe.
             .config("spark.driver.extraClassPath", str(JAR))
             .config("spark.driver.memory", "2g")
             # Doc/ghi cot DATE qua cung 1 mui gio co dinh, khong phu thuoc mui gio may
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.driver.extraJavaOptions", "-Duser.timezone=UTC")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    t0 = time.time()
    with db.connect("src") as src, db.connect("dst") as dst:
        scn = max(current_scn(src), args.min_scn)
        print(f"Chup nguon tai moc SCN = {scn}. Bang co CDC: Debezium phai bat dau doc tu truoc moc nay")
        has_main = any(t.endswith(MAIN_MIRROR) for _, t, _ in pairs)
        has_trigger = has_main and queue_trigger_exists(dst)
        if has_trigger:
            set_queue_trigger(dst, False)
        try:
            prepare_mirror(dst, [t for _, t, _ in pairs])
            for source, target, split_col in pairs:
                t1 = time.time()
                load_table(spark, src, source, target, split_col, scn, args)
                print(f"  nap {source} -> {target}: {time.time() - t1:.1f}s")
            if has_main:
                t1 = time.time()
                create_main_index(dst)
                print(f"  tao {MAIN_INDEX} (MA_CD, MA_HO_GD): {time.time() - t1:.1f}s")
        finally:
            if has_trigger:
                set_queue_trigger(dst, True)
        ok = count_check(src, dst, pairs, scn)
    spark.stop()
    print(f"\nTong thoi gian: {time.time() - t0:.1f}s")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
