"""Ham va task dung chung cho cac DAG: goi Oracle bang user DHUB (ket noi lay tu bien moi
truong cua container) va cac buoc C360 ma DAG khoi tao lan DAG danh muc deu chay."""
import hashlib
import time

from airflow.sdk import Variable, task

from generator import db

SOURCE, SINK = "vss-source", "mirror-sink"
JOB_NRT = "JOB_C360_NEAR_REAL_TIME"
# Cung ten voi jobs/full_load.py (khong import file do: no nap pyspark moi lan Airflow doc DAG)
QUEUE_TRIGGER = "TRG_MIR_NHANKHAU_QUEUE"
# Bang ma view 05 doc ngoai bang nhan khau. Map da tinh hieu luc dia ban theo SYSDATE,
# dan toc / quoc tich join thang theo ID / MA.
BANG_DANH_MUC = ["C360_MAP_DBHC_TINH", "C360_MAP_DBHC_XA", "MIR_VSS_DM_DANTOC", "MIR_VSS_DM_QUOC_TICH"]
BIEN_DAU_VAN_TAY = "c360_dau_van_tay_danh_muc"


def chay(sql, **binds):
    """Chay 1 lenh hoac khoi PL/SQL roi COMMIT."""
    with db.connect("dst") as conn, conn.cursor() as cur:
        cur.execute(sql, binds)
        conn.commit()


def doc(sql, **binds):
    with db.connect("dst") as conn, conn.cursor() as cur:
        cur.execute(sql, binds)
        return cur.fetchall()


def nrt_dang_tat():
    """Job da tat va khong con lo nao dang chay."""
    enabled, state = doc("SELECT ENABLED, STATE FROM USER_SCHEDULER_JOBS WHERE JOB_NAME = :j", j=JOB_NRT)[0]
    return enabled == "FALSE" and state != "RUNNING"


def dau_van_tay_danh_muc():
    """SHA-256 noi dung cac bang danh muc ma C360 phu thuoc: giong nhau thi nap lai C360 cung ra ket qua cu."""
    h = hashlib.sha256()
    for bang in BANG_DANH_MUC:
        h.update(bang.encode())
        for dong in sorted(map(repr, doc(f"SELECT * FROM DHUB.{bang}"))):
            h.update(dong.encode())
    return h.hexdigest()


@task
def khong_chay_chong(dag_khac, ti=None):
    """Khoi tao va danh muc cung TRUNCATE / nap Mirror va tat bat job NRT: khong cho chay chong nhau."""
    if ti.get_dr_count(dag_id=dag_khac, states=["queued", "running"]):
        raise RuntimeError(f"DAG {dag_khac} dang chay, cho no xong roi chay lai")


@task
def tat_near_real_time(timeout=300):
    # force: khong bao loi khi lo dang chay; lo do chay not, ben duoi cho no xong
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
