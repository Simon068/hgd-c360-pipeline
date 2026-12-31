"""Hàm và task dùng chung cho các DAG: gọi Oracle bằng user DHUB (kết nối lấy từ biến môi
trường của container) và các bước C360 mà DAG khởi tạo lẫn DAG danh mục đều chạy."""
import hashlib
import time
from datetime import timedelta

from airflow.sdk import Variable, task

from generator import db
from jobs import cdc_connectors as cdc

SOURCE, SINK = "vss-source", "mirror-sink"
JOB_NRT = "JOB_C360_NEAR_REAL_TIME"
# Cùng tên với jobs/full_load.py (không import file đó: nó nạp pyspark mỗi lần Airflow đọc DAG)
QUEUE_TRIGGER = "TRG_MIR_NHANKHAU_QUEUE"
# Bảng mà view 05 đọc ngoài bảng nhân khẩu. Map đã tính hiệu lực địa bàn theo SYSDATE,
# dân tộc / quốc tịch join thẳng theo ID / MA.
BANG_DANH_MUC = ["C360_MAP_DBHC_TINH", "C360_MAP_DBHC_XA", "MIR_VSS_DM_DANTOC", "MIR_VSS_DM_QUOC_TICH"]
BIEN_DAU_VAN_TAY = "c360_dau_van_tay_danh_muc"
# Có biến này = lần nạp danh mục trước chưa xong: danh mục / Map ở Mirror có thể đang trống hoặc thiếu
BIEN_NAP_DO = "c360_danh_muc_nap_do"
# Giới hạn thời gian mỗi task: Oracle treo hay khóa không nhả thì task báo lỗi thay vì chạy mãi. Bước nặng nhất
# đã đo ở 7,9 triệu người: nạp C360 37 phút, đối soát 64 phút (lúc 2 việc chạy chồng nhau).
GIOI_HAN = timedelta(minutes=30)
GIOI_HAN_DAI = timedelta(hours=2)


def ket_noi(gioi_han=GIOI_HAN):
    """Kết nối DHUB, lệnh nào chạy quá giới hạn thì Oracle hủy lệnh đó và task báo lỗi. execution_timeout của
    Airflow không ngắt được lệnh đang chờ Oracle trả lời (đo 31/12: đặt 5 giây, task dừng sau 60 giây).
    Ngắn hơn giới hạn của task 1 phút để Oracle kịp hủy trước."""
    conn = db.connect("dst")
    conn.call_timeout = int((gioi_han - timedelta(minutes=1)).total_seconds() * 1000)
    return conn


def chay(sql, gioi_han=GIOI_HAN, **binds):
    """Chạy 1 lệnh hoặc khối PL/SQL rồi COMMIT."""
    with ket_noi(gioi_han) as conn, conn.cursor() as cur:
        cur.execute(sql, binds)
        conn.commit()


def doc(sql, **binds):
    with ket_noi() as conn, conn.cursor() as cur:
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
def luong_binh_thuong():
    """Mọi phần của luồng đang chạy: Source, Sink (cả task bên trong), trigger ghi Queue, job Near Real-time."""
    loi = [f"{ten} {tt}" for ten in (SOURCE, SINK) if (tt := cdc.state(ten)) != "RUNNING"]
    if doc("SELECT ENABLED FROM USER_SCHEDULER_JOBS WHERE JOB_NAME = :j", j=JOB_NRT)[0][0] != "TRUE":
        loi.append("job Near Real-time dang tat")
    if doc("SELECT STATUS FROM USER_TRIGGERS WHERE TRIGGER_NAME = :t", t=QUEUE_TRIGGER)[0][0] != "ENABLED":
        loi.append(f"{QUEUE_TRIGGER} dang tat")
    # Lần nạp C360 trước bị ngắt giữa chừng: C360 trống, job Near Real-time vẫn bật nhưng mỗi phút thoát ngay
    if doc("SELECT TAM_DUNG FROM DHUB.C360_SYNC_CONTROL WHERE ID = 1")[0][0]:
        loi.append("C360 dang nap do (TAM_DUNG = 1)")
    if loi:
        raise RuntimeError(f"Luong chua binh thuong ({', '.join(loi)}): sua / chay lai DAG c360_khoi_tao "
                           "truoc; neu do c360_danh_muc dung giua chung thi Clear tu task tat_near_real_time")


@task
def tat_near_real_time(timeout=300):
    dang_bat = doc("SELECT ENABLED FROM USER_SCHEDULER_JOBS WHERE JOB_NAME = :j", j=JOB_NRT)[0][0] == "TRUE"
    # Job đang bật trong khi danh mục nạp dở: có người đã được tính theo danh mục thiếu. Xóa dấu vân tay để
    # lượt này nạp lại C360, dù danh mục nạp xong giống hệt lần nạp C360 trước.
    if dang_bat and Variable.get(BIEN_NAP_DO, default=None):
        Variable.delete(BIEN_DAU_VAN_TAY)
    # force: không báo lỗi khi lô đang chạy; lô đó chạy nốt, bên dưới chờ nó xong
    chay(f"BEGIN DBMS_SCHEDULER.DISABLE('DHUB.{JOB_NRT}', force => TRUE); END;")
    deadline = time.time() + timeout
    while not nrt_dang_tat():
        if time.time() > deadline:
            # Chưa bước nào đụng vào dữ liệu nên bật lại được, không để job nằm tắt tới khi có người thấy
            if dang_bat:
                chay(f"BEGIN DBMS_SCHEDULER.ENABLE('DHUB.{JOB_NRT}'); END;")
            raise RuntimeError(f"Lo Near Real-time van chay sau {timeout}s")
        time.sleep(5)


@task
def lam_moi_map():
    chay("BEGIN DHUB.C360_REFRESH_MAP; END;")


@task(execution_timeout=GIOI_HAN_DAI)
def nap_c360():
    chay("BEGIN DHUB.C360_FULL_LOAD; END;", GIOI_HAN_DAI)


@task
def luu_dau_van_tay():
    """Tách khỏi nap_c360 và chạy sau khi bật Near Real-time: bước này hỏng thì không phải nạp lại C360,
    không để job nằm tắt; đêm sau chỉ nạp lại thêm 1 lần."""
    Variable.set(BIEN_DAU_VAN_TAY, dau_van_tay_danh_muc())
    Variable.delete(BIEN_NAP_DO)


@task
def bat_near_real_time():
    chay(f"BEGIN DBMS_SCHEDULER.ENABLE('DHUB.{JOB_NRT}'); END;")
