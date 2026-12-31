"""Dựng lại toàn luồng Nguồn -> Mirror -> C360 theo đúng thứ tự, chỉ chạy tay (Đề Phần 1 mục 3, tuần 4).

đợi c360_danh_muc chạy xong (nếu đang chạy) -> tắt job Near Real-time -> dừng Source rồi Sink -> Sink bỏ
qua sự kiện cũ, Source đọc lại từ SCN S mới -> Full Load (SCN X >= S) -> bật Sink -> làm mới Map
-> C360_FULL_LOAD -> bật lại job Near Real-time -> kiểm mọi phần của luồng đang chạy (docs, Bước 4 và Bước 8)

Lỗi giữa chừng thì sửa rồi Clear từ task lỗi. source_doc_lai và full_load tự kiểm Sink đang dừng
(full_load kiểm cả job Near Real-time đang tắt), nên Clear lẻ các task này sau khi DAG đã chạy xong
sẽ bị chặn. Full Load chạy Spark ngay trong container: máy ít RAM thì tắt Superset trước khi chạy.
"""
from datetime import timedelta

from airflow.sdk import DAG, Param, task

from _c360 import (GIOI_HAN, GIOI_HAN_DAI, QUEUE_TRIGGER, SINK, SOURCE, bat_near_real_time, cho_xong, doc,
                   lam_moi_map, luong_binh_thuong, luu_dau_van_tay, nap_c360, nrt_dang_tat, tat_near_real_time)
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
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2), "execution_timeout": GIOI_HAN},
    params={"num_partitions": Param(8, type="integer", minimum=1, maximum=16,
                                    description="So phan chia bang nhan khau"),
            "threads": Param(2, type="integer", minimum=1, maximum=16,
                             description="So phan Spark doc / ghi cung luc (RAM tang theo so nay)")},
    tags=["c360"],
):

    @task(execution_timeout=GIOI_HAN_DAI)
    def khong_chay_chong(ti=None):
        cho_xong(ti, "c360_danh_muc")

    @task
    def dung_connector():
        """Dừng Source trước để topic không nhận thêm sự kiện, rồi mới dừng Sink. Nạp lại cấu hình từ file
        lúc cả hai đang dừng: sửa docker/connect/*.json rồi chạy DAG này là có hiệu lực."""
        for name in (SOURCE, SINK):
            if not cdc.stop(name):
                raise RuntimeError(f"{name} chua dung")
        for name in (SOURCE, SINK):
            cdc.put_config(name)

    @task
    def source_doc_lai():
        """Đưa Sink tới cuối topic rồi xóa vị trí đã đọc của Source; trả về S.

        Mọi lần chạy (kể cả retry) đều đưa Sink tới cuối topic ngay sau khi Source dừng: sự kiện
        của lần Source chạy trước đều cũ hơn S mới, để Sink đọc tiếp thì sẽ đè lên Mirror sau Full Load.
        """
        sink_phai_dung("source_doc_lai")
        if not cdc.stop(SOURCE):
            raise RuntimeError(f"{SOURCE} chua dung")
        cdc.skip_to_end(SINK)
        cdc.reset_offsets(SOURCE)
        if not cdc.resume(SOURCE):
            raise RuntimeError(f"{SOURCE} khong RUNNING")
        return cdc.wait_snapshot(SOURCE)

    @task.bash(execution_timeout=GIOI_HAN_DAI)
    def full_load(params=None, ti=None):
        sink_phai_dung("Full Load")
        if not nrt_dang_tat():
            raise RuntimeError("Khong chay Full Load khi job Near Real-time dang bat: "
                               "Clear lai tu dau DAG (khong_chay_chong)")
        s = ti.xcom_pull(task_ids="source_doc_lai")
        return (f"python -m jobs.full_load --num-partitions {params['num_partitions']} "
                f"--threads {params['threads']} --min-scn {s}")

    @task
    def bat_sink():
        # Full Load bị kill giữa chừng thì trigger ghi Queue còn tắt: Sink ghi vào sẽ không lên C360
        if doc("SELECT STATUS FROM USER_TRIGGERS WHERE TRIGGER_NAME = :t", t=QUEUE_TRIGGER)[0][0] != "ENABLED":
            raise RuntimeError(f"{QUEUE_TRIGGER} dang tat: chay lai task full_load")
        if not cdc.resume(SINK):
            raise RuntimeError(f"{SINK} khong RUNNING")

    (khong_chay_chong() >> tat_near_real_time() >> dung_connector() >> source_doc_lai()
     >> full_load() >> bat_sink() >> lam_moi_map() >> nap_c360() >> bat_near_real_time()
     >> [luu_dau_van_tay(), luong_binh_thuong()])
