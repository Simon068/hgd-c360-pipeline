"""Doi soat Nguon <-> Mirror <-> C360 (De Phan 3 muc 1): chay hang ngay 01:00, chay tay truoc / sau bien dong.

Co chi tieu LECH thi task loi va thu lai sau 5 phut: lech do CDC / Near Real-time chua kip se tu het,
lech that thi van loi sau het luot thu. Ket qua tung lan o DHUB.RECON_RUN / RECON_KET_QUA.
"""
from datetime import timedelta

import pendulum
from airflow.sdk import DAG, Param, task

from _c360 import doc
from generator import db

with DAG(
    dag_id="c360_doi_soat",
    schedule="0 1 * * *",
    start_date=pendulum.datetime(2026, 12, 24, tz="Asia/Ho_Chi_Minh"),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    params={"so_mau": Param(1000, type="integer", minimum=1,
                            description="So cong dan nhieu ho lay mau de kiem tra dong moi nhat")},
    tags=["c360"],
):

    @task
    def doi_soat(params=None):
        # Doc ID cua chinh lan goi (CURRVAL cua identity, cung phien): co nguoi chay tay
        # RECON_CHAY cung luc thi MAX(ID) co the la lan cua nguoi khac
        with db.connect("dst") as conn, conn.cursor() as cur:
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

    doi_soat()
