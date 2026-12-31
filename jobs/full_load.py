"""Job Full Load: đồng bộ 4 bảng nguồn VSS -> bảng Mirror DHUB (Đề Phần 1 mục 2).

Chạy từ thư mục gốc repo (cần Java 17 + jars/ojdbc11.jar):
    python -m jobs.full_load
    python -m jobs.full_load --num-partitions 8 --threads 4 --fetchsize 10000 --batchsize 10000
    python -m jobs.full_load --tables VSS_DM_DBHC,VSS_DM_DANTOC     # chỉ nạp một số bảng

Các bước (xem docs/Basic_and_Detail_Design.md, Bước 3):
  1. Lấy SCN hiện tại của nguồn (X); mọi lần đọc đều "AS OF SCN X" nên các luồng đọc song song
     cùng thấy 1 bản chụp (Đề Phần 1 mục 3). Thứ tự vận hành: tạo Debezium Source trước (đọc từ SCN S),
     chạy job này sau (X >= S), tạo Sink cuối cùng -> thay đổi trong [S, X] được phát lại
     bằng upsert/delete theo khóa nên không mất, không trùng (docs, Bước 4). --min-scn S: chụp tại
     max(X, S), vì TIMESTAMP_TO_SCN chỉ cho SCN xấp xỉ.
  2. Tắt trigger ghi Queue của bảng Mirror chính (nếu đã tạo): sau Full Load luôn chạy C360_FULL_LOAD
     (nạp lại cả C360) nên không cần đưa từng dòng vào Queue; Sink phải đang dừng (docs, Bước 4 và Bước 5).
  3. Xóa Unique Index của bảng Mirror chính, TRUNCATE các bảng Mirror (chạy lại không nhân đôi).
  4. Đọc JDBC song song theo MA_CD, ghi thẳng sang Mirror, không .cache()/.repartition().
  5. Tạo lại Unique Index (MA_CD, MA_HO_GD) sau khi nạp, lấy thống kê bảng Mirror chính,
     bật lại trigger (cả khi lỗi giữa chừng).
  6. Đếm số dòng nguồn (AS OF SCN) và Mirror, lệch thì thoát mã lỗi 1.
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

# (bảng nguồn, bảng Mirror, cột chia luồng đọc song song hoặc None nếu bảng nhỏ)
TABLES = [
    ("VSS.VSS_DM_DBHC", "DHUB.MIR_VSS_DM_DBHC", None),
    ("VSS.VSS_DM_DANTOC", "DHUB.MIR_VSS_DM_DANTOC", None),
    ("VSS.VSS_DM_QUOC_TICH", "DHUB.MIR_VSS_DM_QUOC_TICH", None),
    ("VSS.VSS_HO_GD_NHANKHAU", "DHUB.MIR_VSS_HO_GD_NHANKHAU", "MA_CD"),
]
MAIN_MIRROR = "MIR_VSS_HO_GD_NHANKHAU"
MAIN_INDEX = "UX_MIR_NHANKHAU_CD_HO"
QUEUE_TRIGGER = "TRG_MIR_NHANKHAU_QUEUE"
# Cột trong khóa mà nguồn cho để trống: Mirror ghi giá trị thay, cùng giá trị với "ho_trong.gia_tri" trong
# docker/connect/vss-source.json (lý do: docker/connect/ThayGiaTriTrong.java). View 04 đổi lại thành trống.
GIA_TRI_THAY = {"MA_HO_GD": "-"}


def parse_args():
    ap = argparse.ArgumentParser(description="Full Load nguon VSS -> Mirror DHUB")
    ap.add_argument("--num-partitions", type=int, default=8,
                    help="so phan chia bang chinh, moi phan la 1 truy van")
    ap.add_argument("--threads", type=int, default=2,
                    help="so phan doc / ghi cung luc = so ket noi dong thoi vao nguon")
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


def mirror_columns(conn, target):
    """Các cột của bảng Mirror: chỉ đọc đúng các cột này ở nguồn (Mirror nhân khẩu giữ 23 / 111 cột)."""
    owner, name = target.split(".")
    with conn.cursor() as cur:
        cur.execute("SELECT column_name FROM all_tab_columns WHERE owner = :1 AND table_name = :2 "
                    "ORDER BY column_id", [owner, name])
        return [r[0] for r in cur]


def custom_schema(conn, table, columns):
    """Cột NUMBER không precision/scale, trong các cột được đọc.

    Spark mặc định đọc thành DECIMAL(38,10): chỉ còn 28 chữ số phần nguyên, giá trị lớn hơn bị tràn.
    Các cột này ở nguồn là số nguyên mã hóa (ngày YYYYMMDD, cờ trạng thái) -> đọc thành DECIMAL(38,0).
    Lấy danh sách từ từ điển dữ liệu, không viết cứng tên cột.
    """
    owner, name = table.split(".")
    with conn.cursor() as cur:
        cur.execute("SELECT column_name FROM all_tab_columns WHERE owner = :1 AND table_name = :2 "
                    "AND data_type = 'NUMBER' AND data_precision IS NULL AND data_scale IS NULL "
                    "ORDER BY column_id", [owner, name])
        cols = [r[0] for r in cur if r[0] in columns]
    return ", ".join(f"{c} DECIMAL(38,0)" for c in cols)


def ma_cd_predicates(n):
    """Chia việc đọc bảng chính thành n điều kiện WHERE trên cột chuỗi MA_CD.

    Spark mở 1 kết nối cho mỗi điều kiện, chạy cùng lúc tối đa --threads truy vấn vào nguồn.
    Các điều kiện phải rời nhau và phủ kín mọi dòng (kể cả MA_CD có ký tự bất kỳ),
    nếu không sẽ mất hoặc trùng dòng.

    Chọn ORA_HASH(MA_CD, n-1) = i, i = 0..n-1:
      * ORA_HASH trả về đúng 1 giá trị trong 0..n-1 cho mỗi MA_CD -> rời nhau, phủ kín
        (MA_CD NOT NULL, Đề mục 2.1, nên không cần điều kiện riêng cho NULL)
      * Băm đều trên mọi ký tự -> các luồng cân bằng, kể cả khi mọi MA_CD cùng tiền tố '01'
      * Không cần truy vấn thêm để tính mốc như cách chia theo khoảng giá trị
    Nguồn không có index trên MA_CD nên mỗi điều kiện là 1 lần quét toàn bảng:
    chia nhiều phần để mỗi lần đọc nhỏ, còn số lần quét đồng thời do --threads giữ. RAM của Spark tăng theo
    --threads: 8 luồng trong container Airflow 3 GB bị dừng vì hết RAM, 2 luồng thì đủ (đo 30/12).
    """
    return [f"ORA_HASH(MA_CD, {n - 1}) = {i}" for i in range(n)]


def prepare_mirror(conn, targets):
    """Xóa Unique Index bảng chính (nếu có) rồi TRUNCATE các bảng Mirror sẽ nạp."""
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


def gather_main_stats(conn):
    """Lấy thống kê bảng Mirror chính (số dòng, số MA_CD khác nhau).

    Oracle chỉ tự lấy vào ban đêm. Chưa có thống kê thì mỗi lô Near Real-time quét cả bảng Mirror thay vì
    đi index: ở 3 triệu công dân 1 lô 5.000 người mất 90 giây, có thống kê còn 4 giây (đo 28/12).
    no_invalidate => FALSE: bỏ kế hoạch thực thi cũ còn trong bộ nhớ.
    """
    with conn.cursor() as cur:
        cur.execute(f"BEGIN DBMS_STATS.GATHER_TABLE_STATS(USER, '{MAIN_MIRROR}', no_invalidate => FALSE); END;")


def load_table(spark, src_conn, dst_conn, source, target, split_col, scn, args):
    columns = mirror_columns(dst_conn, target)
    props = jdbc_props("src", fetchsize=args.fetchsize)
    schema = custom_schema(src_conn, source, columns)
    if schema:
        props["customSchema"] = schema
    cot = [f"NVL({c}, '{GIA_TRI_THAY[c]}') AS {c}" if c in GIA_TRI_THAY else c for c in columns]
    snapshot = f"(SELECT {', '.join(cot)} FROM {source} AS OF SCN {scn}) t"
    predicates = ma_cd_predicates(args.num_partitions) if split_col else None
    df = spark.read.jdbc(jdbc_url(), snapshot, predicates=predicates, properties=props)
    df.write.jdbc(jdbc_url(), target, mode="append",
                  properties=jdbc_props("dst", batchsize=args.batchsize,
                                        isolationLevel="READ_COMMITTED"))


def count_check(src_conn, dst_conn, pairs, scn):
    """So dòng nguồn (tại SCN đã nạp) và Mirror. Trả về True nếu khớp hết."""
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
             .master(f"local[{args.threads}]")
             # Đưa driver vào classpath lúc khởi động JVM (local mode). Không dùng spark.jars:
             # trên Windows nó gọi Hadoop FileSystem và đòi HADOOP_HOME/winutils.exe.
             .config("spark.driver.extraClassPath", str(JAR))
             .config("spark.driver.memory", "2g")
             # Đọc/ghi cột DATE qua cùng 1 múi giờ cố định, không phụ thuộc múi giờ máy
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
                load_table(spark, src, dst, source, target, split_col, scn, args)
                print(f"  nap {source} -> {target}: {time.time() - t1:.1f}s")
            if has_main:
                t1 = time.time()
                create_main_index(dst)
                print(f"  tao {MAIN_INDEX} (MA_CD, MA_HO_GD): {time.time() - t1:.1f}s")
                t1 = time.time()
                gather_main_stats(dst)
                print(f"  lay thong ke {MAIN_MIRROR}: {time.time() - t1:.1f}s")
        finally:
            if has_trigger:
                set_queue_trigger(dst, True)
        ok = count_check(src, dst, pairs, scn)
    spark.stop()
    print(f"\nTong thoi gian: {time.time() - t0:.1f}s")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
