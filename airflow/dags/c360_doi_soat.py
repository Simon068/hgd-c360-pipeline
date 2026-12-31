"""Đối soát Nguồn <-> Mirror <-> C360 (Đề Phần 3 mục 1): chạy hằng ngày 01:00, chạy tay trước / sau biến động.

Có chỉ tiêu LECH thì task lỗi và thử lại sau 5 phút: lệch do CDC / Near Real-time chưa kịp sẽ tự hết,
lệch thật thì vẫn lỗi sau lần thử lại (chỉ 1 lần: ở 7,9 triệu người mỗi lần đối soát mất khoảng 30 phút).
Luồng chưa được dựng lần nào thì bỏ qua.
DAG khởi tạo / danh mục đang chạy thì đợi xong mới đối soát: C360 trống lúc đang nạp lại sẽ báo LECH giả.
Kết quả từng lần ở DHUB.RECON_RUN / RECON_KET_QUA.
"""
from datetime import timedelta

import pendulum
from airflow.sdk import DAG, Param, task

from _c360 import GIOI_HAN_DAI, cho_xong, da_khoi_tao, doc, ket_noi

with DAG(
    dag_id="c360_doi_soat",
    schedule="0 1 * * *",
    start_date=pendulum.datetime(2026, 12, 24, tz="Asia/Ho_Chi_Minh"),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=5), "execution_timeout": timedelta(hours=4)},
    params={"so_mau": Param(1000, type="integer", minimum=1,
                            description="So cong dan nhieu ho lay mau de kiem tra dong moi nhat")},
    tags=["c360"],
):

    @task
    def doi_soat(params=None, ti=None):
        # Đợi ngay trong task này để lần thử lại cũng đợi (có người bấm khởi tạo lúc đang đối soát)
        cho_xong(ti, "c360_khoi_tao", "c360_danh_muc")
        # Đọc ID của chính lần gọi (CURRVAL của identity, cùng phiên): có người chạy tay
        # RECON_CHAY cùng lúc thì MAX(ID) có thể là lần của người khác
        with ket_noi(GIOI_HAN_DAI) as conn, conn.cursor() as cur:
            cur.execute("BEGIN DHUB.RECON_CHAY(p_so_mau => :n); END;", n=params["so_mau"])
            cur.execute("SELECT SEQUENCE_NAME FROM USER_TAB_IDENTITY_COLS WHERE TABLE_NAME = 'RECON_RUN'")
            cur.execute(f"SELECT {cur.fetchone()[0]}.CURRVAL FROM DUAL")
            run_id = cur.fetchone()[0]
        ket_qua = doc("SELECT KET_QUA FROM DHUB.RECON_RUN WHERE ID = :r", r=run_id)[0][0]
        lech = doc("SELECT NHOM, CHI_TIEU, PHAM_VI, GIA_TRI_1, GIA_TRI_2 FROM DHUB.RECON_KET_QUA "
                   "WHERE RUN_ID = :r AND KET_QUA = 'LECH'", r=run_id)
        print(f"RECON_RUN {run_id}: {ket_qua}")
        for dong in lech:
            print("  LECH", *dong)
        if ket_qua != "DAT":
            raise RuntimeError(f"Doi soat lan {run_id}: {len(lech)} chi tieu LECH")
        return run_id

    da_khoi_tao() >> doi_soat()
