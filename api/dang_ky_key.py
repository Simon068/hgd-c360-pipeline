"""Đăng ký / cập nhật 1 API key (Đề Phần 3 mục 3: DB chỉ lưu mã băm SHA-256 của key).

Key gốc chỉ nằm trong docker/.env (biến --bien); script đọc biến đó, băm, ghi mã băm vào DHUB.API_KEY.
Chạy bằng user DHUB, từ thư mục gốc repo:
    python -m api.dang_ky_key --ten demo    --bien API_KEY_DEMO    --scopes tra_cuu,tra_cuu_lo,tim_kiem,thay_doi
    python -m api.dang_ky_key --ten tra_cuu --bien API_KEY_TRA_CUU --scopes tra_cuu
Thu hồi key: UPDATE DHUB.API_KEY SET TRANG_THAI = 0 WHERE TEN = '<ten>'; COMMIT;
"""
import argparse
import hashlib
import os

from generator import db        # nạp docker/.env, kết nối user DHUB

SCOPES = {"tra_cuu", "tra_cuu_lo", "tim_kiem", "thay_doi"}

SQL = """MERGE INTO DHUB.API_KEY k
USING (SELECT :ten AS TEN FROM dual) s ON (k.TEN = s.TEN)
WHEN MATCHED THEN UPDATE SET k.KEY_HASH = :ma_bam, k.SCOPES = :scopes, k.TRANG_THAI = 1
WHEN NOT MATCHED THEN INSERT (TEN, KEY_HASH, SCOPES) VALUES (:ten, :ma_bam, :scopes)"""


def main():
    ap = argparse.ArgumentParser(description="Dang ky API key (luu SHA-256)")
    ap.add_argument("--ten", required=True, help="ten he thong dung key")
    ap.add_argument("--bien", required=True, help="ten bien trong docker/.env chua key goc")
    ap.add_argument("--scopes", required=True, help="cach nhau dau phay: " + ",".join(sorted(SCOPES)))
    a = ap.parse_args()

    scopes = [s.strip() for s in a.scopes.split(",") if s.strip()]
    sai = set(scopes) - SCOPES
    if sai or not scopes:
        raise SystemExit(f"Scope khong hop le: {sai or '(rong)'}")
    key = os.environ.get(a.bien)
    if not key:
        raise SystemExit(f"Chua co bien {a.bien} trong docker/.env")

    ma_bam = hashlib.sha256(key.encode("utf-8")).hexdigest()
    with db.connect("dst") as conn:
        with conn.cursor() as cur:
            cur.execute(SQL, {"ten": a.ten, "ma_bam": ma_bam, "scopes": ",".join(scopes)})
        conn.commit()
    print(f"Da luu key '{a.ten}', scope: {','.join(scopes)}")


if __name__ == "__main__":
    main()
