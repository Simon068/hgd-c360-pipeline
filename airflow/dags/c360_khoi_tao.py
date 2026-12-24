"""Dung lai toan luong Nguon -> Mirror -> C360 theo dung thu tu, chi chay tay (De Phan 1 muc 3, tuan 4).

khong chay chong c360_danh_muc -> tat job Near Real-time -> dung Source roi Sink -> Sink bo qua su kien
cu, Source doc lai tu SCN S moi -> Full Load (SCN X >= S) -> bat Sink -> lam moi Map -> C360_FULL_LOAD
-> bat lai job Near Real-time (docs, Buoc 4 va Buoc 8)

Loi giua chung thi sua roi Clear tu task loi. source_doc_lai va full_load tu kiem Sink dang dung
(full_load kiem ca job Near Real-time dang tat), nen Clear le cac task nay sau khi DAG da chay xong
se bi chan. Full Load chay Spark ngay trong container: tat Superset truoc khi chay.
"""
from datetime import timedelta

from airflow.sdk import DAG, Param, task

from _c360 import (QUEUE_TRIGGER, SINK, SOURCE, bat_near_real_time, doc, khong_chay_chong, lam_moi_map,
                   nap_c360, nrt_dang_tat, tat_near_real_time)
from jobs import cdc_connectors as cdc


def sink_phai_dung(buoc):
    sink = cdc.state(SINK)
    if sink != "STOPPED":
        raise RuntimeError(f"Khong chay {buoc} khi Sink {sink}: Clear lai tu dau DAG (khong_chay_chong)")


with DAG(
    dag_id="c360_khoi_tao",
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
    params={"num_partitions": Param(8, type="integer", minimum=1, maximum=16,
                                    description="So luong Spark doc song song bang nhan khau")},
    tags=["c360"],
):

    @task
    def dung_connector():
        """Dung Source truoc de topic khong nhan them su kien, roi moi dung Sink."""
        for name in (SOURCE, SINK):
            if not cdc.stop(name):
                raise RuntimeError(f"{name} chua dung")

    @task
    def source_doc_lai():
        """Dua Sink toi cuoi topic roi xoa vi tri da doc cua Source; tra ve S.

        Moi lan chay (ke ca retry) deu dua Sink toi cuoi topic ngay sau khi Source dung: su kien
        cua lan Source chay truoc deu cu hon S moi, de Sink doc tiep thi se de len Mirror sau Full Load.
        """
        sink_phai_dung("source_doc_lai")
        if not cdc.stop(SOURCE):
            raise RuntimeError(f"{SOURCE} chua dung")
        cdc.skip_to_end(SINK)
        cdc.reset_offsets(SOURCE)
        if not cdc.resume(SOURCE):
            raise RuntimeError(f"{SOURCE} khong RUNNING")
        return cdc.wait_snapshot(SOURCE)

    @task.bash
    def full_load(params=None, ti=None):
        sink_phai_dung("Full Load")
        if not nrt_dang_tat():
            raise RuntimeError("Khong chay Full Load khi job Near Real-time dang bat: "
                               "Clear lai tu dau DAG (khong_chay_chong)")
        s = ti.xcom_pull(task_ids="source_doc_lai")
        return f"python -m jobs.full_load --num-partitions {params['num_partitions']} --min-scn {s}"

    @task
    def bat_sink():
        # Full Load bi kill giua chung thi trigger ghi Queue con tat: Sink ghi vao se khong len C360
        if doc("SELECT STATUS FROM USER_TRIGGERS WHERE TRIGGER_NAME = :t", t=QUEUE_TRIGGER)[0][0] != "ENABLED":
            raise RuntimeError(f"{QUEUE_TRIGGER} dang tat: chay lai task full_load")
        if not cdc.resume(SINK):
            raise RuntimeError(f"{SINK} khong RUNNING")

    (khong_chay_chong("c360_danh_muc") >> tat_near_real_time() >> dung_connector() >> source_doc_lai()
     >> full_load() >> bat_sink() >> lam_moi_map() >> nap_c360() >> bat_near_real_time())
