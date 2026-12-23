"""REST API tra cuu C360 (De Phan 3 muc 3). Thiet ke: docs/Basic_and_Detail_Design.md, Buoc 7.2.

Chay local (tu thu muc goc repo):  .venv/Scripts/python.exe -m uvicorn api.main:app --port 8000
Chay container:                    docker compose -f docker/docker-compose.yml --profile api up -d --build
Tai lieu tuong tac:                http://localhost:8000/docs
"""
import base64
import time
from contextlib import asynccontextmanager
from datetime import datetime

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
    audit.dung()                # ghi not audit con trong hang doi roi moi dong pool
    db.dong()


app = FastAPI(title="Tra cuu C360", lifespan=lifespan)


@app.middleware("http")
async def ghi_audit(request: Request, call_next):
    """Moi lan goi 4 API (ke ca bi tu choi / loi) -> dong audit. API dat request.state.audit
    = [(tham_so, ma_http, so_ket_qua), ...]; khong dat (vd bi tu choi) thi ghi theo URL."""
    t0, luc = time.perf_counter(), audit.bay_gio()
    request.state.api = request.state.key_ten = request.state.audit = None
    ma_http = 500
    try:
        response = await call_next(request)
        ma_http = response.status_code
        return response
    finally:
        if request.state.api:               # chi 4 API, khong ghi /docs
            ms = round((time.perf_counter() - t0) * 1000)
            url = request.url.path + (f"?{request.url.query}" if request.url.query else "")
            for tham_so, ma, so in request.state.audit or [(url, ma_http, 0)]:
                audit.ghi((luc, request.state.key_ten, request.state.api, tham_so[:1000], ma, so, ms))


# Cac API viet bang `def` (khong async): FastAPI chay trong nhom luong, xem api/db.py.

# ---------- Do ma qua 3 tang (API 1 dung cho 1 ma, API 2 cho ca lo) ----------
def do_ma(ds):
    """ds: list ma khong trung. Tra ve {ma: ket_qua}; ket_qua co trang_thai 200 / 404 / 409."""
    n = next(k for k in queries.CO_BIND if k >= len(ds))
    binds = {f"m{i}": v for i, v in enumerate(ds + [ds[-1]] * (n - len(ds)))}
    khop = {m: [] for m in ds}
    for r in db.doc(queries.sql_do_ma(n), binds):
        khop[r.pop("KHOA")].append(r)

    kq = {}
    for ma, rows in khop.items():
        if not rows:
            kq[ma] = {"ma": ma, "trang_thai": 404}
            continue
        # SQL tra ve ca 3 tang, o day chon tang dau tien tim thay; tang 1 la PK nen toi da 1 nguoi
        tang = min(r["TANG"] for r in rows)
        chon = [{k: v for k, v in r.items() if k != "TANG"} for r in rows if r["TANG"] == tang]
        if len(chon) == 1:
            kq[ma] = {"ma": ma, "trang_thai": 200, "tang": queries.TANG[tang], "ca_nhan": chon[0]}
        else:   # 1 ma cu / 1 so dinh danh khop >= 2 nguoi: khong tu chon, tra danh sach ung vien
            kq[ma] = {"ma": ma, "trang_thai": 409, "tang": queries.TANG[tang], "ung_vien": chon}
    return kq


def so_ket_qua(kq):
    """So nguoi tra ve: 200 -> 1, 404 -> 0, 409 -> so ung vien."""
    if kq["trang_thai"] == 409:
        return len(kq["ung_vien"])
    return 1 if kq["trang_thai"] == 200 else 0


# ---------- API 3 (khai bao TRUOC /{ma}, neu khong 'tim-kiem' bi hieu la 1 ma) ----------
@app.get("/api/v1/ca-nhan/tim-kiem", dependencies=[Depends(can_quyen("tim_kiem"))])
def tim_kiem(request: Request,
                   ho_ten: str = Query(min_length=1, max_length=250, description="co dau hoac khong dau"),
                   ngay_sinh: str = Query(pattern=r"^\d{4}(\d{2}(\d{2})?)?$",
                                          description="YYYY, YYYYMM hoac YYYYMMDD")):
    rows = db.doc(queries.SQL_TIM_KIEM, {"ho_ten": ho_ten, "ngay_sinh": ngay_sinh,
                                               "so_dong": config.TIM_KIEM_TOI_DA + 1})
    con_nua = len(rows) > config.TIM_KIEM_TOI_DA        # lay du 1 dong de biet con hay het
    rows = rows[:config.TIM_KIEM_TOI_DA]
    request.state.audit = [(f"ho_ten={ho_ten};ngay_sinh={ngay_sinh}", 200, len(rows))]
    return {"so_ket_qua": len(rows), "con_nua": con_nua, "ket_qua": rows}


# ---------- API 4 ----------
def tao_con_tro(row):
    """Con tro = (SYNC_DATE, ID) cua dong cuoi trang, ma hoa base64 cho gon tren URL."""
    tho = f"{row['SYNC_DATE']:%Y%m%d%H%M%S}|{row['ID']}"
    return base64.urlsafe_b64encode(tho.encode()).decode()


def giai_con_tro(con_tro):
    try:
        sd, id_ = base64.urlsafe_b64decode(con_tro.encode()).decode().split("|", 1)
        return datetime.strptime(sd, "%Y%m%d%H%M%S"), id_
    except ValueError:
        raise HTTPException(422, "cursor khong hop le")


@app.get("/api/v1/ca-nhan/thay-doi", dependencies=[Depends(can_quyen("thay_doi"))])
def thay_doi(request: Request, cursor: str | None = None,
                   so_dong: int = Query(500, ge=1, le=config.TRANG_TOI_DA)):
    params = {"do_tre": config.DO_TRE_GIAY, "so_dong": so_dong + 1}
    if cursor:
        params["sd"], params["id"] = giai_con_tro(cursor)
    rows = db.doc(queries.sql_thay_doi(bool(cursor)), params)
    con_nua = len(rows) > so_dong
    rows = rows[:so_dong]
    request.state.audit = [(cursor or "(trang dau)", 200, len(rows))]
    # het du lieu van tra con tro: lan sau goi lai bang con tro nay de lay phan moi phat sinh
    return {"so_ban_ghi": len(rows), "con_nua": con_nua,
            "cursor_tiep": tao_con_tro(rows[-1]) if rows else cursor, "ket_qua": rows}


# ---------- API 2 ----------
class LoMa(BaseModel):
    danh_sach_ma: list[str] = Field(min_length=1, max_length=config.LO_TOI_DA)


@app.post("/api/v1/ca-nhan/tra-cuu-lo", dependencies=[Depends(can_quyen("tra_cuu_lo"))])
def tra_cuu_lo(request: Request, body: LoMa):
    ds = list(dict.fromkeys(m.strip() for m in body.danh_sach_ma if m.strip()))   # bo trung, giu thu tu
    if not ds:
        raise HTTPException(422, "danh_sach_ma rong")
    kq = do_ma(ds)
    request.state.audit = [(m, kq[m]["trang_thai"], so_ket_qua(kq[m])) for m in ds]
    return {"so_ma": len(ds), "ket_qua": [kq[m] for m in ds]}


# ---------- API 1 (khai bao cuoi) ----------
@app.get("/api/v1/ca-nhan/{ma}", dependencies=[Depends(can_quyen("tra_cuu"))])
def tra_cuu(request: Request, ma: str = Path(min_length=1, max_length=50)):
    ma = ma.strip()
    kq = do_ma([ma])[ma]
    request.state.audit = [(ma, kq["trang_thai"], so_ket_qua(kq))]
    if kq["trang_thai"] == 404:
        raise HTTPException(404, f"Khong tim thay '{ma}' theo MA_SO_BHXH, MA_SO_BHXH_CU, SO_DINH_DANH")
    return JSONResponse(status_code=kq["trang_thai"], content=jsonable_encoder(kq))
