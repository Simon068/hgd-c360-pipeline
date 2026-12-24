"""Xác thực X-API-Key và kiểm scope (Đề Phần 3 mục 3, Bảo mật)."""
import hashlib

from fastapi import Header, HTTPException, Request

from api import db, queries


def can_quyen(scope):
    """Dependency gắn vào từng API. scope = tên API: tra_cuu, tra_cuu_lo, tim_kiem, thay_doi."""
    def kiem_tra(request: Request, x_api_key: str | None = Header(default=None)):
        request.state.api = scope              # audit ghi cả những lần bị từ chối
        if not x_api_key:
            raise HTTPException(401, "Thieu header X-API-Key")
        # DB chỉ lưu SHA-256 của key: băm key nhận được rồi tìm theo mã băm
        ma_bam = hashlib.sha256(x_api_key.encode("utf-8")).hexdigest()
        rows = db.doc(queries.SQL_KEY, {"ma_bam": ma_bam})
        if not rows:
            raise HTTPException(401, "X-API-Key khong hop le hoac da thu hoi")
        request.state.key_ten = rows[0]["TEN"]
        if scope not in rows[0]["SCOPES"].split(","):
            raise HTTPException(403, f"Key khong co quyen '{scope}'")
    return kiem_tra
