"""REST API tra cứu C360 (Đề Phần 3 mục 3). Thiết kế: docs/Basic_and_Detail_Design.md, Bước 7.2.

Chạy local (từ thư mục gốc repo):  .venv/Scripts/python.exe -m uvicorn api.main:app --port 8000
Chạy container:                    docker compose -f docker/docker-compose.yml --profile api up -d --build
Tài liệu tương tác:                http://localhost:8000/docs
"""
import base64
import json
import sys
import time
from contextlib import asynccontextmanager
from datetime import datetime

import oracledb
from fastapi import Depends, FastAPI, HTTPException, Path, Query, Request
from fastapi.encoders import jsonable_encoder
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from api import audit, config, db, queries
from api.auth import can_quyen


@asynccontextmanager
async def lifespan(app):
    db.mo()
    audit.bat_dau()
    yield
    audit.dung()                # ghi nốt audit còn trong hàng đợi rồi mới đóng pool
    db.dong()


# Quá max_body_size thì trả 413 ngay, không đọc hết body vào RAM. Lúc này chưa kiểm key nên không ghi audit.
app = FastAPI(title="Tra cuu C360", lifespan=lifespan, max_body_size=config.BODY_TOI_DA)


@app.exception_handler(db.KhongPhanHoi)
def loi_oracle(request: Request, e: db.KhongPhanHoi):
    print(f"[api] Oracle khong phan hoi: {e}", file=sys.stderr)
    return JSONResponse(status_code=503, content={"detail": "Co so du lieu khong phan hoi, thu lai sau"})


@app.middleware("http")
async def ghi_audit(request: Request, call_next):
    """Mỗi lần gọi 4 API (kể cả bị từ chối / lỗi) -> dòng audit. API đặt request.state.audit
    = [(tham_so, ma_http, so_ket_qua), ...]; không đặt (vd bị từ chối) thì ghi theo URL."""
    t0, luc = time.perf_counter(), audit.bay_gio()
    request.state.api = request.state.key_ten = request.state.audit = None
    ma_http = 500
    try:
        response = await call_next(request)
        ma_http = response.status_code
        return response
    finally:
        if request.state.api:               # chỉ 4 API, không ghi /docs
            ms = round((time.perf_counter() - t0) * 1000)
            url = request.url.path + (f"?{request.url.query}" if request.url.query else "")
            for tham_so, ma, so in request.state.audit or [(url, ma_http, 0)]:
                audit.ghi((luc, request.state.key_ten, request.state.api, tham_so[:1000], ma, so, ms))


# Các API viết bằng `def` (không async): FastAPI chạy trong nhóm luồng, xem api/db.py.

# ---------- Đọc C360 (cả 4 API) ----------
def chan_khi_dang_nap():
    if db.doc(queries.SQL_TAM_DUNG, {})[0]["TAM_DUNG"]:
        raise HTTPException(503, "C360 dang nap lai, thu lai sau")


def doc_c360(sql, params):
    """Đang nạp lại thì C360 trống: trả 503, không trả 404 như thể không có người đó.
    Xem cờ cả trước và sau khi đọc: lần nạp có thể bắt đầu, hoặc vừa xong, trong lúc câu lệnh chạy."""
    chan_khi_dang_nap()
    try:
        rows = db.doc(sql, params)
    except oracledb.Error:      # TRUNCATE cắt ngang câu đang đọc (ORA-08103)
        chan_khi_dang_nap()
        raise
    chan_khi_dang_nap()
    return rows


# ---------- Dò mã qua 3 tầng (API 1 dùng cho 1 mã, API 2 cho cả lô) ----------
def do_ma(ds):
    """ds: list mã không trùng. Trả về {ma: ket_qua}; ket_qua có trang_thai 200 / 404 / 409."""
    n = next(k for k in queries.CO_BIND if k >= len(ds))
    binds = {f"m{i}": v for i, v in enumerate(ds + [ds[-1]] * (n - len(ds)))}
    khop = {m: [] for m in ds}
    for r in doc_c360(queries.sql_do_ma(n), binds):
        khop[r.pop("KHOA")].append(r)

    kq = {}
    for ma, rows in khop.items():
        if not rows:
            kq[ma] = {"ma": ma, "trang_thai": 404}
            continue
        # SQL trả về cả 3 tầng, ở đây chọn tầng đầu tiên tìm thấy; tầng 1 là PK nên tối đa 1 người
        tang = min(r["TANG"] for r in rows)
        chon = [{k: v for k, v in r.items() if k != "TANG"} for r in rows if r["TANG"] == tang]
        if len(chon) == 1:
            kq[ma] = {"ma": ma, "trang_thai": 200, "tang": queries.TANG[tang], "ca_nhan": chon[0]}
        else:   # 1 mã cũ / 1 số định danh khớp >= 2 người: không tự chọn, trả danh sách ứng viên
            kq[ma] = {"ma": ma, "trang_thai": 409, "tang": queries.TANG[tang], "ung_vien": chon}
    return kq


def so_ket_qua(kq):
    """Số người trả về: 200 -> 1, 404 -> 0, 409 -> số ứng viên."""
    if kq["trang_thai"] == 409:
        return len(kq["ung_vien"])
    return 1 if kq["trang_thai"] == 200 else 0


# ---------- API 3 (khai báo trước /{ma}, nếu không 'tim-kiem' bị hiểu là 1 mã) ----------
@app.get("/api/v1/ca-nhan/tim-kiem", dependencies=[Depends(can_quyen("tim_kiem"))])
def tim_kiem(request: Request,
             ho_ten: str = Query(min_length=1, max_length=250, description="co dau hoac khong dau"),
             ngay_sinh: str = Query(pattern=r"^\d{4}(\d{2}(\d{2})?)?$",
                                    description="YYYY, YYYYMM hoac YYYYMMDD")):
    rows = doc_c360(queries.SQL_TIM_KIEM, {"ho_ten": ho_ten, "ngay_sinh": ngay_sinh,
                                           "so_dong": config.TIM_KIEM_TOI_DA + 1})
    con_nua = len(rows) > config.TIM_KIEM_TOI_DA        # lấy dư 1 dòng để biết còn hay hết
    rows = rows[:config.TIM_KIEM_TOI_DA]
    request.state.audit = [(f"ho_ten={ho_ten};ngay_sinh={ngay_sinh}", 200, len(rows))]
    return {"so_ket_qua": len(rows), "con_nua": con_nua, "ket_qua": rows}


# ---------- API 4 ----------
def tao_con_tro(row):
    """Con trỏ = (SYNC_DATE, ID, mã) của dòng cuối trang, mã hóa base64 cho gọn trên URL."""
    tho = json.dumps([f"{row['SYNC_DATE']:%Y%m%d%H%M%S}", row["ID"] or "-", row["MA_SO_BHXH"]])
    return base64.urlsafe_b64encode(tho.encode()).decode()


def giai_con_tro(con_tro):
    try:
        sd, id_, ma = json.loads(base64.urlsafe_b64decode(con_tro.encode()))
        return {"sd": datetime.strptime(sd, "%Y%m%d%H%M%S"), "id": str(id_), "ma": str(ma)}
    except (ValueError, TypeError):
        raise HTTPException(422, "cursor khong hop le")


@app.get("/api/v1/ca-nhan/thay-doi", dependencies=[Depends(can_quyen("thay_doi"))])
def thay_doi(request: Request, cursor: str | None = None,
             so_dong: int = Query(500, ge=1, le=config.TRANG_TOI_DA)):
    params = {"do_tre": config.DO_TRE_GIAY, "so_dong": so_dong + 1}
    if cursor:
        params |= giai_con_tro(cursor)
    rows = doc_c360(queries.sql_thay_doi(bool(cursor)), params)
    con_nua = len(rows) > so_dong
    rows = rows[:so_dong]
    request.state.audit = [(cursor or "(trang dau)", 200, len(rows))]
    # hết dữ liệu vẫn trả con trỏ: lần sau gọi lại bằng con trỏ này để lấy phần mới phát sinh
    return {"so_ban_ghi": len(rows), "con_nua": con_nua,
            "cursor_tiep": tao_con_tro(rows[-1]) if rows else cursor, "ket_qua": rows}


# ---------- API 2 ----------
class LoMa(BaseModel):
    danh_sach_ma: list[str] = Field(min_length=1, max_length=config.LO_TOI_DA)


@app.post("/api/v1/ca-nhan/tra-cuu-lo", dependencies=[Depends(can_quyen("tra_cuu_lo"))])
def tra_cuu_lo(request: Request, body: LoMa):
    ds = list(dict.fromkeys(m.strip() for m in body.danh_sach_ma if m.strip()))   # bỏ trùng, giữ thứ tự
    if not ds:
        raise HTTPException(422, "danh_sach_ma rong")
    # Mã quá dài không thể khớp cột nào: trả 422 cho riêng mã đó (như API 1), không gửi xuống Oracle.
    # Tham số từ 32.768 ký tự trở lên làm lỗi cả câu lệnh, các mã đúng trong lô cũng mất kết quả.
    kq = {m: {"ma": m, "trang_thai": 422} for m in ds if len(m) > config.MA_DAI_TOI_DA}
    if hop_le := [m for m in ds if m not in kq]:
        kq |= do_ma(hop_le)
    request.state.audit = [(m, kq[m]["trang_thai"], so_ket_qua(kq[m])) for m in ds]
    return {"so_ma": len(ds), "ket_qua": [kq[m] for m in ds]}


# ---------- API 1 (khai báo cuối) ----------
@app.get("/api/v1/ca-nhan/{ma}", dependencies=[Depends(can_quyen("tra_cuu"))])
def tra_cuu(request: Request, ma: str = Path(min_length=1, max_length=config.MA_DAI_TOI_DA)):
    ma = ma.strip()
    kq = do_ma([ma])[ma]
    request.state.audit = [(ma, kq["trang_thai"], so_ket_qua(kq))]
    if kq["trang_thai"] == 404:
        raise HTTPException(404, f"Khong tim thay '{ma}' theo MA_SO_BHXH, MA_SO_BHXH_CU, SO_DINH_DANH")
    return JSONResponse(status_code=kq["trang_thai"], content=jsonable_encoder(kq))
