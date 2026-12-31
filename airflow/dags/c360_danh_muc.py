"""Đồng bộ 3 bảng danh mục Nguồn -> Mirror theo lịch (CDC chỉ đọc bảng chính), chạy 00:30 hằng ngày.

(luồng đã dựng, c360_khoi_tao không chạy) -> luồng đang bình thường -> tắt job Near Real-time ->
Full Load 3 bảng danh mục -> làm mới Map -> (danh mục đổi) C360_FULL_LOAD -> bật lại job Near Real-time ->
đưa người có ngày sinh / ngày sửa vừa hết là tương lai vào Queue

Luồng đang bình thường = job Near Real-time bật, Sink RUNNING, trigger ghi Queue bật. DAG khởi tạo hỏng
giữa chừng (Mirror / C360 dở dang) mà chưa sửa thì DAG này dừng ngay, không chạy đè lên trạng thái đó.

c360_khoi_tao đang chạy hoặc đang đợi thì bỏ qua cả lượt: DAG đó cũng nạp danh mục, Map và C360.

Chỉ nạp lại C360 khi Map / danh mục mà view 05 dùng khác lần nạp C360 trước: nạp lại khi không đổi
vẫn ra cùng kết quả nhưng đổi SYNC_DATE cả bảng (API 4 trả cả bảng) và làm C360 rỗng trong lúc nạp.
So sau khi làm mới Map vì hiệu lực địa bàn tính theo SYSDATE: danh mục không đổi vẫn có thể
có xã hết hiệu lực qua đêm. Đối soát 01:00 kiểm tra kết quả lần chạy này.
Ngày sinh và ngày sửa cũng so với SYSDATE nhưng chỉ vài người đổi mỗi ngày: đưa vào Queue thay vì nạp lại
C360. Sang năm mới thì cùng bước này tính lại nhóm tuổi của bảng tổng hợp. Chạy sau khi bật Near Real-time
để bước này hỏng cũng không bỏ job tắt.
"""
from datetime import timedelta

import pendulum
from airflow.sdk import DAG, Variable, task

from _c360 import (BIEN_DAU_VAN_TAY, JOB_NRT, QUEUE_TRIGGER, SINK, bat_near_real_time, da_khoi_tao, dang_chay,
                   dau_van_tay_danh_muc, doc, lam_moi_map, nap_c360, nrt_dang_tat, tat_near_real_time)
from generator import db
from jobs import cdc_connectors as cdc

DANH_MUC = "VSS_DM_DBHC,VSS_DM_DANTOC,VSS_DM_QUOC_TICH"

with DAG(
    dag_id="c360_danh_muc",
    schedule="30 0 * * *",
    start_date=pendulum.datetime(2026, 12, 24, tz="Asia/Ho_Chi_Minh"),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
    tags=["c360"],
):

    @task.short_circuit
    def khong_chay_chong(ti=None):
        if dang_chay(ti, "c360_khoi_tao"):
            print("DAG c360_khoi_tao dang chay, da gom viec cua DAG nay -> bo qua luot nay")
            return False
        return True

    @task
    def luong_binh_thuong():
        loi = []
        if doc("SELECT ENABLED FROM USER_SCHEDULER_JOBS WHERE JOB_NAME = :j", j=JOB_NRT)[0][0] != "TRUE":
            loi.append("job Near Real-time dang tat")
        if (sink := cdc.state(SINK)) != "RUNNING":
            loi.append(f"Sink {sink}")
        if doc("SELECT STATUS FROM USER_TRIGGERS WHERE TRIGGER_NAME = :t", t=QUEUE_TRIGGER)[0][0] != "ENABLED":
            loi.append(f"{QUEUE_TRIGGER} dang tat")
        if loi:
            raise RuntimeError(f"Luong chua binh thuong ({', '.join(loi)}): sua / chay lai DAG c360_khoi_tao "
                               "truoc; neu do chinh DAG nay dung giua chung thi Clear tu task tat_near_real_time")

    @task.bash
    def full_load_danh_muc():
        if not nrt_dang_tat():
            raise RuntimeError("Khong chay Full Load danh muc khi job Near Real-time dang bat: "
                               "Clear lai tu task tat_near_real_time")
        return f"python -m jobs.full_load --tables {DANH_MUC}"

    # Chỉ bỏ qua task ngay sau (nap_c360); bat_near_real_time vẫn chạy theo trigger_rule của nó
    @task.short_circuit(ignore_downstream_trigger_rules=False)
    def danh_muc_doi():
        doi = dau_van_tay_danh_muc() != Variable.get(BIEN_DAU_VAN_TAY, default=None)
        print("Danh muc doi so voi lan nap C360 truoc -> nap lai C360" if doi else
              "Danh muc khong doi -> bo qua nap lai C360")
        return doi

    @task
    def xep_lai_theo_ngay():
        with db.connect("dst") as conn, conn.cursor() as cur:
            so_dong = cur.var(int)
            cur.callproc("DHUB.C360_XEP_LAI_THEO_NGAY", [so_dong])
        print(f"{so_dong.getvalue()} nguoi co ngay sinh / ngay sua can tinh lai -> Queue")

    (da_khoi_tao() >> khong_chay_chong() >> luong_binh_thuong() >> tat_near_real_time()
     >> full_load_danh_muc() >> lam_moi_map() >> danh_muc_doi() >> nap_c360()
     >> bat_near_real_time.override(trigger_rule="none_failed")() >> xep_lai_theo_ngay())
