"""Hàm và task dùng chung cho các DAG: gọi Oracle bằng user DHUB (kết nối lấy từ biến môi
trường của container) và các bước C360 mà DAG khởi tạo lẫn DAG danh mục đều chạy."""
import hashlib
import time

from airflow.sdk import Variable, task

from generator import db

SOURCE, SINK = "vss-source", "mirror-sink"
JOB_NRT = "JOB_C360_NEAR_REAL_TIME"
# Cùng tên với jobs/full_load.py (không import file đó: nó nạp pyspark mỗi lần Airflow đọc DAG)
QUEUE_TRIGGER = "TRG_MIR_NHANKHAU_QUEUE"
# Bảng mà view 05 đọc ngoài bảng nhân khẩu. Map đã tính hiệu lực địa bàn theo SYSDATE,
# dân tộc / quốc tịch join thẳng theo ID / MA.
BANG_DANH_MUC = ["C360_MAP_DBHC_TINH", "C360_MAP_DBHC_XA", "MIR_VSS_DM_DANTOC", "MIR_VSS_DM_QUOC_TICH"]
BIEN_DAU_VAN_TAY = "c360_dau_van_tay_danh_muc"


def chay(sql, **binds):
    """Chạy 1 lệnh hoặc khối PL/SQL rồi COMMIT."""
    with db.connect("dst") as conn, conn.cursor() as cur:
        cur.execute(sql, binds)
        conn.commit()


def doc(sql, **binds):
    with db.connect("dst") as conn, conn.cursor() as cur:
        cur.execute(sql, binds)
        return cur.fetchall()


def nrt_dang_tat():
    """Job đã tắt và không còn lô nào đang chạy."""
    enabled, state = doc("SELECT ENABLED, STATE FROM USER_SCHEDULER_JOBS WHERE JOB_NAME = :j", j=JOB_NRT)[0]
    return enabled == "FALSE" and state != "RUNNING"


def dau_van_tay_danh_muc():
    """SHA-256 nội dung các bảng danh mục mà C360 phụ thuộc: giống nhau thì nạp lại C360 cũng ra kết quả cũ."""
    h = hashlib.sha256()
    for bang in BANG_DANH_MUC:
        h.update(bang.encode())
        for dong in sorted(map(repr, doc(f"SELECT * FROM DHUB.{bang}"))):
            h.update(dong.encode())
    return h.hexdigest()


@task.short_circuit
def da_khoi_tao():
    """Môi trường mới: Airflow chạy ngay lượt theo lịch gần nhất, lúc luồng chưa được dựng. C360 chưa nạp
    thành công lần nào thì bỏ qua mọi task sau; đã nạp rồi thì luôn chạy, Mirror / C360 trống vẫn báo lỗi."""
    da_nap = doc("SELECT COUNT(*) FROM DHUB.C360_SYNC_LOG WHERE LOAI = 'FULL_LOAD' AND TRANG_THAI = 'OK'")[0][0] > 0
    if not da_nap:
        print("C360 chua nap lan nao -> bo qua, chay DAG c360_khoi_tao truoc")
    return da_nap


# 3 DAG không chạy chồng nhau: khởi tạo và danh mục cùng TRUNCATE / nạp bảng và tắt bật job Near Real-time,
# đối soát chạy lúc bảng đang nạp dở thì báo LECH giả. Chỉ đợi theo 1 chiều để không có 2 DAG đợi lẫn nhau:
#   c360_danh_muc  gặp khởi tạo             -> bỏ qua lượt này, không đợi
#   c360_khoi_tao  gặp danh mục             -> đợi
#   c360_doi_soat  gặp khởi tạo / danh mục  -> đợi
def dang_chay(ti, dag_khac):
    return ti.get_dr_count(dag_id=dag_khac, states=["queued", "running"]) > 0


def cho_xong(ti, *dag_khac, timeout=5400):
    """Đợi các DAG kia chạy xong. Lượt danh mục có nạp lại C360 lâu nhất đã đo: 38 phút (7,9 triệu người)."""
    deadline = time.time() + timeout
    while dang := [d for d in dag_khac if dang_chay(ti, d)]:
        if time.time() > deadline:
            raise RuntimeError(f"DAG {', '.join(dang)} van chay sau {timeout // 60} phut")
        print(f"Doi DAG {', '.join(dang)} chay xong", flush=True)
        time.sleep(30)


@task
def tat_near_real_time(timeout=300):
    # force: không báo lỗi khi lô đang chạy; lô đó chạy nốt, bên dưới chờ nó xong
    chay(f"BEGIN DBMS_SCHEDULER.DISABLE('DHUB.{JOB_NRT}', force => TRUE); END;")
    deadline = time.time() + timeout
    while not nrt_dang_tat():
        if time.time() > deadline:
            raise RuntimeError(f"Lo Near Real-time van chay sau {timeout}s")
        time.sleep(5)


@task
def lam_moi_map():
    chay("BEGIN DHUB.C360_REFRESH_MAP; END;")


@task
def nap_c360():
    chay("BEGIN DHUB.C360_FULL_LOAD; END;")
    Variable.set(BIEN_DAU_VAN_TAY, dau_van_tay_danh_muc())


@task
def bat_near_real_time():
    chay(f"BEGIN DBMS_SCHEDULER.ENABLE('DHUB.{JOB_NRT}'); END;")
