"""3 bang danh muc: doc tu file CSV that (helper gui 22/12/2026), them ca xa mo ho.

File CSV nam o config.DANH_MUC_DIR, ten dang DM_DBHC_<thoi_gian>.csv, DM_DAN_TOC_<thoi_gian>.csv,
DM_QUOC_TICH_<thoi_gian>.csv (*.csv da nam trong .gitignore, khong day len repo).

Danh muc dia ban that lech voi mo ta cua De muc 2.4. Lam theo du lieu that (QA #3):
  - khong co cot STATUS -> ghi NULL
  - ma tinh 2 so ('01', khong co duoi TTT); MA_CHA cua tinh = '0003' (dong TW da het hieu luc),
    khong phai NULL -> nhan dien tinh bang IS_CAP_XA = 0
  - cot DM_VUNG_ID khong co trong bang nguon -> bo
Bang nhan khau van ghi ma tinh dang 'NNTTT' nhu De Phan 1 muc 1 (xem nk_tinh).
"""
import csv
from datetime import datetime
from pathlib import Path

from generator import config

DBHC_COLUMNS = ["ID", "MA_DBHC", "MA_CHA", "TEN", "TINH_TRANG", "MA_DBHC_SN",
                "IS_LT", "IS_CAP_XA", "NGAY_HIEU_LUC", "NGAY_HET_HIEU_LUC"]
DBHC_NUMBER_COLS = {"ID", "IS_LT", "IS_CAP_XA"}
DBHC_DATE_COLS = {"NGAY_HIEU_LUC", "NGAY_HET_HIEU_LUC"}

# Danh muc that khong co ma xa cu nao nam trong MA_DBHC_SN cua >= 2 xa moi, nhung De Phan 1 muc 1
# yeu cau cai ca nay (QA #4). THEM NGOAI DU LIEU THAT: chep 1 ma xa cu that sang MA_DBHC_SN
# cua them 1 xa moi. (ma xa cu, xa moi nhan them ma do)
MO_HO_THEM = [
    ("00006", "00025"),  # 00006 thuoc xa 00008 (Ha Noi) -> them vao 00025 (Ha Noi): mo ho CUNG tinh
    ("11956", "25747"),  # 11956 thuoc xa 11953 (Hung Yen) -> them vao 25747 (TP.HCM): mo ho KHAC tinh
]


# ---------- Doc CSV ----------
def _find_csv(prefix):
    files = sorted(Path(config.DANH_MUC_DIR).glob(f"{prefix}_*.csv"))
    if len(files) != 1:
        raise FileNotFoundError(
            f"Can dung 1 file {prefix}_*.csv trong '{config.DANH_MUC_DIR}', tim thay {len(files)}")
    return files[0]


def _read_csv(prefix):
    with open(_find_csv(prefix), encoding="utf-8-sig", newline="") as f:
        return list(csv.DictReader(f))


def _num(s):
    return int(s) if s != "" else None


def _ts(s):                         # '2025-06-30 23:59:59.000'; o rong -> NULL
    return datetime.strptime(s, "%Y-%m-%d %H:%M:%S.%f") if s else None


def _dbhc_value(col, s):
    if col in DBHC_NUMBER_COLS:
        return _num(s)
    if col in DBHC_DATE_COLS:
        return _ts(s)
    return s if s != "" else None


def dang_hieu_luc(r, now):
    """Cung dieu kien voi view V_C360_DM_DBHC_HL (sql/c360/01_dm_views.sql)."""
    return (r["TINH_TRANG"] == "1"
            and (r["NGAY_HIEU_LUC"] is None or r["NGAY_HIEU_LUC"] <= now)
            and (r["NGAY_HET_HIEU_LUC"] is None or r["NGAY_HET_HIEU_LUC"] > now))


def add_mo_ho(rows, now):
    """Ap MO_HO_THEM len danh sach dong (dict). Bao loi neu CSV doi khien cap ma khong con dung."""
    xa = {r["MA_DBHC"]: r for r in rows if r["IS_CAP_XA"] == 1 and dang_hieu_luc(r, now)}
    for old, target in MO_HO_THEM:
        owners = [m for m, r in xa.items() if old in (r["MA_DBHC_SN"] or "").split(";") and m != old]
        if len(owners) != 1 or target not in xa or target in owners:
            raise ValueError(f"MO_HO_THEM ({old}, {target}) khong con hop voi CSV, chon lai cap ma")
        # xa dich co the de trong MA_DBHC_SN (CSV co vai xa nhu vay): khi do chi ghi ma cu,
        # khong noi chuoi de tranh ghi 'None;...' xuong nguon
        sn = xa[target]["MA_DBHC_SN"]
        xa[target]["MA_DBHC_SN"] = f"{sn};{old}" if sn else old
    return rows


def load_dbhc(now):
    """Danh muc dia ban tu CSV + ca mo ho. Tra ve list tuple theo DBHC_COLUMNS."""
    rows = [{c: _dbhc_value(c, r[c]) for c in DBHC_COLUMNS} for r in _read_csv("DM_DBHC")]
    add_mo_ho(rows, now)
    return [tuple(r[c] for c in DBHC_COLUMNS) for r in rows]


# ---------- Bang tra cuu cho anomalies.py / delta.py ----------
def nk_tinh(ma):
    """Ma tinh danh muc ('01') -> dang ghi o bang nhan khau ('01TTT'), De Phan 1 muc 1."""
    return ma[:2] + "TTT"


def address_lookups(dbhc_rows, now):
    """Tu danh muc (list tuple theo DBHC_COLUMNS), dung cac bang tra cuu ma anomalies.py can.

    now: moc so hieu luc, nen la SYSDATE cua DB (cung moc voi view 01).
    """
    rows = [dict(zip(DBHC_COLUMNS, r)) for r in dbhc_rows]
    active = [r for r in rows if dang_hieu_luc(r, now)]
    tinh_rows = [r for r in active if r["IS_CAP_XA"] == 0]
    tinh_ma = {r["MA_DBHC"] for r in tinh_rows}
    xa_rows = [r for r in active if r["IS_CAP_XA"] == 1 and r["MA_CHA"] in tinh_ma]

    current_xa = [(nk_tinh(r["MA_CHA"]), r["MA_DBHC"]) for r in xa_rows]   # (tinh, xa)
    owners = {}                                             # ma cu -> [(xa_moi, tinh)]
    for r in xa_rows:
        for old in (r["MA_DBHC_SN"] or "").split(";"):
            if old and old != r["MA_DBHC"]:
                owners.setdefault(old, []).append((r["MA_DBHC"], nk_tinh(r["MA_CHA"])))
    old_xa = [(old, lst[0][0], lst[0][1]) for old, lst in owners.items() if len(lst) == 1]
    ambiguous_xa = {old: [t for _, t in lst] for old, lst in owners.items() if len(lst) > 1}

    old_tinh = {}                                           # tinh moi -> [ma cu NNTTT]
    for r in tinh_rows:
        olds = [c for c in (r["MA_DBHC_SN"] or "").split(";") if c and c != r["MA_DBHC"]]
        if olds:
            old_tinh[nk_tinh(r["MA_DBHC"])] = [nk_tinh(c) for c in olds]

    return {
        "current_xa": current_xa,
        "old_xa": old_xa,                                   # [(ma_cu, xa_moi, tinh)]
        "ambiguous_xa": ambiguous_xa,                       # {ma_cu: [tinh...]}
        "old_tinh": old_tinh,                               # {'33TTT': ['34TTT'], ...}
        "tinh_codes": sorted({t for t, _ in current_xa}),
        "now": now,                                         # SYSDATE: moc tren cua MODIFY_DATE, ngay sinh
    }


# ---------- Dan toc, quoc tich ----------
DANTOC_COLUMNS = ["ID", "CAN_CU", "MA", "NGAY_HL", "NGAY_HET_HL", "TEN"]
QUOC_TICH_COLUMNS = ["ID", "MA", "TEN"]


def load_dan_toc():
    return [(int(r["ID"]), r["CAN_CU"], r["MA"], _ts(r["NGAY_HL"]), _ts(r["NGAY_HET_HL"]), r["TEN"])
            for r in _read_csv("DM_DAN_TOC")]


def load_quoc_tich():
    return [(int(r["ID"]), r["MA"], r["TEN"]) for r in _read_csv("DM_QUOC_TICH")]


def dan_toc_lookup(dan_toc_rows):
    """Ty le gan DM_DAN_TOC_ID cho nguoi moi: Kinh (MA '01') theo config, cac ID con lai chia deu.

    Lay ca dong da het hieu luc: De muc 2.2 join theo ID, khong xet hieu luc.
    """
    ids = [r[0] for r in dan_toc_rows]
    kinh = [r[0] for r in dan_toc_rows if r[2] == "01"]
    others = len(ids) - len(kinh)
    weights = [config.DAN_TOC_KINH_RATE / len(kinh) if i in kinh
               else (1 - config.DAN_TOC_KINH_RATE) / others for i in ids]
    return {"dan_toc_ids": ids, "dan_toc_weights": weights}
