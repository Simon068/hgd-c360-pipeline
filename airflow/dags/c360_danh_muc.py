"""Dong bo 3 bang danh muc Nguon -> Mirror theo lich (QA #2: CDC chi doc bang chinh), chay 00:30 hang ngay.

khong chay chong c360_khoi_tao -> luong dang binh thuong -> tat job Near Real-time -> Full Load 3 bang
danh muc -> lam moi Map -> (danh muc doi) C360_FULL_LOAD -> bat lai job Near Real-time

Luong dang binh thuong = job Near Real-time bat, Sink RUNNING, trigger ghi Queue bat. DAG khoi tao hong
giua chung (Mirror / C360 do dang) ma chua sua thi DAG nay dung ngay, khong chay de len trang thai do.

Chi nap lai C360 khi Map / danh muc ma view 05 dung khac lan nap C360 truoc: nap lai khi khong doi
van ra cung ket qua nhung doi SYNC_DATE ca bang (API 4 tra ca bang) va lam C360 rong trong luc nap.
So sau khi lam moi Map vi hieu luc dia ban tinh theo SYSDATE: danh muc khong doi van co the
co xa het hieu luc qua dem. Doi soat 01:00 kiem tra ket qua lan chay nay.
"""
from datetime import timedelta

import pendulum
from airflow.sdk import DAG, Variable, task

from _c360 import (BIEN_DAU_VAN_TAY, JOB_NRT, QUEUE_TRIGGER, SINK, bat_near_real_time, dau_van_tay_danh_muc,
                   doc, khong_chay_chong, lam_moi_map, nap_c360, nrt_dang_tat, tat_near_real_time)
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

    # Chi bo qua task ngay sau (nap_c360); bat_near_real_time van chay theo trigger_rule cua no
    @task.short_circuit(ignore_downstream_trigger_rules=False)
    def danh_muc_doi():
        doi = dau_van_tay_danh_muc() != Variable.get(BIEN_DAU_VAN_TAY, default=None)
        print("Danh muc doi so voi lan nap C360 truoc -> nap lai C360" if doi else
              "Danh muc khong doi -> bo qua nap lai C360")
        return doi

    (khong_chay_chong("c360_khoi_tao") >> luong_binh_thuong() >> tat_near_real_time() >> full_load_danh_muc()
     >> lam_moi_map() >> danh_muc_doi() >> nap_c360() >> bat_near_real_time.override(trigger_rule="none_failed")())
