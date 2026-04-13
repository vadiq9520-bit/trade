#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
SCREENER.PY v2 — Auto-Scanner Tickere Dan Toma
Functioneaza FARA yfinance/tradingview-screener instalate.
Foloseste requests HTTP direct spre Yahoo Finance API.
"""
import os, time, json, logging, sqlite3, threading, csv as _csv_mod
from datetime import datetime, timedelta
from typing import Optional
from concurrent.futures import ThreadPoolExecutor, as_completed

logger = logging.getLogger("screener")
BASE_DIR    = os.path.dirname(os.path.abspath(__file__))
SCREENER_DB = os.path.join(BASE_DIR, "data", "screener.db")
FINVIZ_DB   = os.path.join(BASE_DIR, "finviz_cache.db")
FINVIZ_CSV  = os.path.join(BASE_DIR, "finviz.csv")
os.makedirs(os.path.join(BASE_DIR, "data"), exist_ok=True)

# ── Librarii optionale ────────────────────────────────────────────────────────
_TV_OK = _YF_OK = _PD_OK = _REQ_OK = False
try:
    import pandas as pd; _PD_OK = True
except: pd = None
try:
    import requests as _req; _REQ_OK = True
except: _req = None; logger.warning("[Screener] requests neinstalat")
try:
    import yfinance as yf; _YF_OK = True
except: yf = None
try:
    from tradingview_screener import Query, Column; _TV_OK = True
except: Query = Column = None

_CRITERIA_DEFAULT = {
    "price_min": 2.0,          "price_max": 20.0,
    "mktcap_min": 50_000_000,  "mktcap_max": 500_000_000,
    "float_min": 1_000_000,    "float_max": 50_000_000,
    "premarket_gain_min": 15.0,"volume_min": 50_000,
    "volume_ratio_min": 2.5,   "require_pattern": True,
    "max_results": 50,         "scan_interval_min": 15,
    "exchanges": ["NASDAQ","NYSE","AMEX"],
    "relax_outside_premarket": True,
}

_CRITERIA_FILE = os.path.join(
    os.path.dirname(os.path.abspath(__file__)), "data", "scanner_criteria.json"
)

def _load_criteria_from_disk() -> dict:
    """Incarca criteriile din data/scanner_criteria.json; fallback la _CRITERIA_DEFAULT."""
    if os.path.exists(_CRITERIA_FILE):
        try:
            with open(_CRITERIA_FILE, encoding="utf-8") as _f:
                saved = json.load(_f)
            merged = {**_CRITERIA_DEFAULT, **saved}
            return merged
        except Exception:
            pass
    return dict(_CRITERIA_DEFAULT)

def save_criteria_to_disk(criteria: dict):
    """Salveaza criteriile curente in data/scanner_criteria.json."""
    try:
        os.makedirs(os.path.dirname(_CRITERIA_FILE), exist_ok=True)
        with open(_CRITERIA_FILE, "w", encoding="utf-8") as _f:
            json.dump(criteria, _f, indent=2, ensure_ascii=False)
    except Exception as _e:
        logger.warning(f"[Screener] save_criteria_to_disk: {_e}")

DEFAULT_CRITERIA = _load_criteria_from_disk()
_last_diagnostics: dict = {"updated_at": None}
_diag_lock = threading.Lock()


def _diag_set(data: dict):
    payload = dict(data or {})
    payload["updated_at"] = datetime.now().isoformat()
    with _diag_lock:
        _last_diagnostics.clear()
        _last_diagnostics.update(payload)


def get_last_diagnostics() -> dict:
    with _diag_lock:
        return dict(_last_diagnostics)

def _is_premarket_hours() -> bool:
    now = datetime.utcnow()
    if now.weekday() >= 5: return False
    return 9 <= now.hour < 14

def _effective_criteria(crit: dict) -> dict:
    c = dict(crit)
    if c.get("relax_outside_premarket", True) and not _is_premarket_hours():
        c["premarket_gain_min"] = 5.0
    return c

# ── DB ────────────────────────────────────────────────────────────────────────
def _init_db():
    with sqlite3.connect(SCREENER_DB) as conn:
        conn.executescript("""
            PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;
            CREATE TABLE IF NOT EXISTS scan_results (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                scan_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                ticker TEXT NOT NULL, price REAL, price_change_pct REAL,
                premarket_gain REAL, volume INTEGER, volume_ratio REAL,
                market_cap REAL, float_shares REAL, rsi_14 REAL,
                pattern_name TEXT, pattern_score REAL, dt_modules TEXT,
                ai_score REAL, source TEXT DEFAULT 'screener', added_to_wl INTEGER DEFAULT 0,
                UNIQUE(scan_time, ticker));
            CREATE INDEX IF NOT EXISTS idx_scan_ticker ON scan_results(ticker);
            CREATE INDEX IF NOT EXISTS idx_scan_time ON scan_results(scan_time);
        """)
_init_db()

def _save_result(r: dict):
    try:
        with sqlite3.connect(SCREENER_DB) as conn:
            conn.execute("""INSERT OR REPLACE INTO scan_results
                (scan_time,ticker,price,price_change_pct,premarket_gain,volume,
                 volume_ratio,market_cap,float_shares,rsi_14,pattern_name,
                 pattern_score,dt_modules,ai_score,source)
                VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (datetime.now().isoformat(), r.get("ticker",""), r.get("price"),
                 r.get("price_change_pct"), r.get("premarket_gain"), r.get("volume"),
                 r.get("volume_ratio"), r.get("market_cap"), r.get("float_shares"),
                 r.get("rsi_14"), r.get("pattern_name"), r.get("pattern_score"),
                 json.dumps(r.get("dt_modules",[])), r.get("ai_score"), r.get("source","screener")))
    except Exception as e: logger.debug(f"[Screener] save: {e}")

def get_recent_results(hours: int = 24, limit: int = 100) -> list:
    try:
        cutoff = (datetime.now()-timedelta(hours=hours)).isoformat()
        cols = ["ticker","price","price_change_pct","premarket_gain","volume",
                "volume_ratio","market_cap","float_shares","rsi_14","pattern_name",
                "pattern_score","dt_modules","ai_score","source","scan_time","added_to_wl"]
        with sqlite3.connect(SCREENER_DB) as conn:
            rows = conn.execute(f"""SELECT {','.join(cols)} FROM scan_results
                WHERE scan_time>=?
                  AND id IN (SELECT MAX(id) FROM scan_results GROUP BY ticker)
                ORDER BY ai_score DESC, scan_time DESC LIMIT ?""",
                (cutoff, limit)).fetchall()
        results = []
        for row in rows:
            d = dict(zip(cols, row))
            try: d["dt_modules"] = json.loads(d["dt_modules"] or "[]")
            except: d["dt_modules"] = []
            results.append(d)
        return results
    except Exception as e:
        logger.error(f"[Screener] get_recent: {e}"); return []

# ── Yahoo Finance HTTP direct ─────────────────────────────────────────────────
_YF_HDR = {"User-Agent":"Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
            "Accept":"application/json,text/html"}

def _yf_quote(ticker: str) -> dict:
    if not _REQ_OK: return {}
    try:
        r = _req.get(f"https://query1.finance.yahoo.com/v8/finance/chart/{ticker}?range=1d&interval=1d&includePrePost=true",
                     headers=_YF_HDR, timeout=10)
        if r.status_code != 200: return {}
        return r.json().get("chart",{}).get("result",[{}])[0].get("meta",{})
    except Exception as e: logger.debug(f"[Screener] yf_quote {ticker}: {e}"); return {}

def _yf_summary(ticker: str) -> dict:
    if not _REQ_OK: return {}
    try:
        r = _req.get(f"https://query1.finance.yahoo.com/v10/finance/quoteSummary/{ticker}?modules=summaryDetail,defaultKeyStatistics,price",
                     headers=_YF_HDR, timeout=12)
        if r.status_code != 200: return {}
        return r.json().get("quoteSummary",{}).get("result",[{}])[0] or {}
    except Exception as e: logger.debug(f"[Screener] yf_summary {ticker}: {e}"); return {}

def _fetch_ticker(ticker: str) -> dict:
    base = {"ticker":ticker,"price":0.0,"price_change_pct":0.0,"premarket_gain":0.0,
            "volume":0,"avg_volume":1,"volume_ratio":0.0,"market_cap":0.0,
            "float_shares":0.0,"rsi_14":None,"company":ticker,"source":"http"}
    # metoda 1: yfinance
    if _YF_OK:
        try:
            t = yf.Ticker(ticker); fi = t.fast_info; full = t.info
            price = float(getattr(fi,"last_price",0) or full.get("currentPrice") or full.get("regularMarketPrice") or 0)
            if price > 0:
                avg_v = int(getattr(fi,"three_month_average_volume",0) or full.get("averageVolume") or 1)
                reg_v = int(getattr(fi,"last_volume",0) or full.get("volume") or 0)
                prev  = float(getattr(fi,"previous_close",0) or full.get("previousClose") or price)
                pre_p = float(full.get("preMarketPrice") or 0)
                base.update({"price":round(price,4),
                    "price_change_pct":round((price/max(prev,1e-10)-1)*100,2),
                    "premarket_gain":round((pre_p/max(prev,1e-10)-1)*100,2) if pre_p else 0.0,
                    "volume":reg_v,"avg_volume":avg_v,
                    "volume_ratio":round(reg_v/max(avg_v,1),2),
                    "market_cap":float(full.get("marketCap") or 0),
                    "float_shares":float(full.get("floatShares") or 0),
                    "company":full.get("shortName",ticker),"source":"yfinance"})
                return base
        except: pass
    # metoda 2: HTTP direct
    if _REQ_OK:
        try:
            meta = _yf_quote(ticker)
            if meta:
                price = float(meta.get("regularMarketPrice") or meta.get("chartPreviousClose") or 0)
                prev  = float(meta.get("chartPreviousClose") or meta.get("previousClose") or price)
                pre_p = float(meta.get("preMarketPrice") or 0)
                reg_v = int(meta.get("regularMarketVolume") or 0)
                if price > 0:
                    base.update({"price":round(price,4),
                        "price_change_pct":round((price/max(prev,1e-10)-1)*100,2),
                        "premarket_gain":round((pre_p/max(prev,1e-10)-1)*100,2) if pre_p else 0.0,
                        "volume":reg_v})
            summ = _yf_summary(ticker)
            if summ:
                pd2 = summ.get("price",{}); ks = summ.get("defaultKeyStatistics",{})
                sd  = summ.get("summaryDetail",{})
                mc  = float((pd2.get("marketCap") or {}).get("raw") or 0)
                fl  = float((ks.get("floatShares") or {}).get("raw") or 0)
                av  = int((sd.get("averageVolume") or {}).get("raw") or
                          (sd.get("averageVolume10days") or {}).get("raw") or 1)
                if mc:  base["market_cap"]   = mc
                if fl:  base["float_shares"] = fl
                if av>1:
                    base["avg_volume"] = av
                    base["volume_ratio"] = round(base["volume"]/max(av,1), 2)
                base["company"] = pd2.get("shortName") or pd2.get("longName") or ticker
        except Exception as e: logger.debug(f"[Screener] http {ticker}: {e}")
    return base

def _rsi_http(ticker: str) -> Optional[float]:
    if not _REQ_OK: return None
    try:
        r = _req.get(f"https://query1.finance.yahoo.com/v8/finance/chart/{ticker}?range=3mo&interval=1d",
                     headers=_YF_HDR, timeout=12)
        if r.status_code != 200: return None
        data   = r.json()
        result = data.get("chart",{}).get("result",[{}])[0]
        closes = [c for c in result.get("indicators",{}).get("quote",[{}])[0].get("close",[]) if c]
        if len(closes) < 15: return None
        import numpy as np
        cl = np.array(closes[-30:], dtype=float)
        d  = np.diff(cl)
        ag = np.where(d>0,d,0)[-14:].mean()
        al = np.where(d<0,-d,0)[-14:].mean()
        return round(float(100-100/(1+ag/(al+1e-10))), 1)
    except: return None

def _patterns(ticker: str) -> dict:
    res = {"pattern_name":None,"pattern_score":0.0,"dt_modules":[]}
    if not _REQ_OK: return res
    try:
        import numpy as np
        r = _req.get(f"https://query1.finance.yahoo.com/v8/finance/chart/{ticker}?range=3mo&interval=1d",
                     headers=_YF_HDR, timeout=12)
        if r.status_code != 200: return res
        qt = r.json().get("chart",{}).get("result",[{}])[0].get("indicators",{}).get("quote",[{}])[0]
        cl = np.array([v for v in (qt.get("close") or []) if v], dtype=float)
        hi = np.array([v for v in (qt.get("high")  or []) if v], dtype=float)
        lo = np.array([v for v in (qt.get("low")   or []) if v], dtype=float)
        op = np.array([v for v in (qt.get("open")  or []) if v], dtype=float)
        vol= np.array([v for v in (qt.get("volume")or []) if v], dtype=float)
        if len(cl)<10: return res
        triggered=[]; score=0.0

        # M6 Parabolic Short
        try:
            if len(cl)>=10:
                r6=cl[-1]/(cl[-10]+1e-10)
                if r6>=3.0:
                    n50=cl[-10]+(cl[-1]-cl[-10])*0.5
                    triggered.append({"module":"M6 Parabolic Short","score":35,"details":f"Ratio {r6:.1f}x | Nivel50=${n50:.2f}"})
                    score+=35
        except: pass

        # M7 Double Top
        try:
            if len(hi)>=20:
                pks=[]
                for i in range(4,min(len(hi),30)-4):
                    idx=len(hi)-1-i
                    if 4<=idx<len(hi)-4 and hi[idx]>=max(hi[max(0,idx-4):idx]) and hi[idx]>=max(hi[idx+1:idx+5]):
                        pks.append(hi[idx])
                if len(pks)>=2:
                    sim=abs(pks[0]-pks[1])/(max(pks[0],pks[1])+1e-10)
                    if sim<=0.04:
                        triggered.append({"module":"M7 Double Top","score":30,"details":f"${pks[0]:.2f}/${pks[1]:.2f} ±{sim*100:.1f}%"})
                        score+=30
        except: pass

        # H&S
        try:
            if len(hi)>=30:
                last=hi[-30:]; pks=[]
                for i in range(4,len(last)-4):
                    if last[i]>=max(last[max(0,i-4):i]) and last[i]>=max(last[i+1:i+5]):
                        pks.append((i,last[i]))
                if len(pks)>=3:
                    p1,p2,p3=pks[-3][1],pks[-2][1],pks[-1][1]
                    if p2>p1 and p2>p3 and abs(p1-p3)/(max(p1,p3)+1e-10)<=0.08:
                        triggered.append({"module":"H&S Bearish","score":25,"details":f"Cap=${p2:.2f} U=${p1:.2f}/${p3:.2f}"})
                        score+=25
        except: pass

        # Bear Flag
        try:
            if len(cl)>=15:
                drop=(cl[-5]-cl[-10])/(cl[-10]+1e-10)*100
                rng=(max(cl[-5:])-min(cl[-5:]))/(cl[-5]+1e-10)*100
                if drop<=-10 and rng<=5:
                    triggered.append({"module":"Bear Flag","score":20,"details":f"Drop {drop:.1f}% Range {rng:.1f}%"})
                    score+=20
        except: pass

        # RSI
        try:
            d2=np.diff(cl); ag=np.where(d2>0,d2,0)[-14:].mean(); al=np.where(d2<0,-d2,0)[-14:].mean()
            rsi_v=100-100/(1+ag/(al+1e-10))
            if rsi_v>=70:
                triggered.append({"module":"RSI Overbought","score":15,"details":f"RSI={rsi_v:.1f}"})
                score+=15
            elif rsi_v>=65:
                triggered.append({"module":"RSI Near OB","score":8,"details":f"RSI={rsi_v:.1f}"})
                score+=8
        except: pass

        # Near 52w High
        try:
            h52=float(hi.max()); dist=(h52-cl[-1])/(h52+1e-10)*100
            if dist<=5:
                triggered.append({"module":"Near 52w High","score":10,"details":f"{dist:.1f}% de ${h52:.2f}"})
                score+=10
        except: pass

        # M1 Bounce & Short
        try:
            if len(cl)>=20 and len(op)>=1:
                gain_b=(hi.max()-op[0])/(op[0]+1e-10)*100
                req=30.0 if op[0]<15 else 25.0
                if gain_b>=req and len(vol)>=5 and cl[-1]-cl[-5]>0 and vol[-1]-vol[-5]<0:
                    triggered.append({"module":"M1 Bounce & Short","score":28,"details":f"Crestere {gain_b:.1f}% + divergenta"})
                    score+=28
        except: pass

        # M5 Gap & Go
        try:
            if len(cl)>=2 and len(op)>=1:
                gap=(op[0]-cl[-2])/(cl[-2]+1e-10)*100
                if gap>=70:
                    push=(hi[:10].max()-op[0])/(op[0]+1e-10)*100
                    if 15<=push<=20:
                        triggered.append({"module":"M5 Gap & Go","score":32,"details":f"Gap +{gap:.0f}% Push {push:.1f}%"})
                        score+=32
        except: pass

        # M9 1-2-3
        try:
            if len(cl)>=40:
                si=int(cl.argmin()); sp=cl[si]; pks=[]
                for pi in range(si+3,len(hi)-3):
                    if hi[pi]>=max(hi[max(0,pi-3):pi]) and hi[pi]>=max(hi[pi+1:pi+4]):
                        pks.append(hi[pi])
                if len(pks)>=3:
                    p1,p2,p3=pks[0],pks[1],pks[2]
                    g1=(p1-sp)/(sp+1e-10); g2=(p2-p1)/(p1+1e-10); g3=(p3-p2)/(p2+1e-10)
                    if 0.5<=g1<=0.7 and 0.5<=g2<=0.7 and 0.5<=g3<=0.7:
                        triggered.append({"module":"M9 Pattern 1-2-3","score":35,"details":f"Soclu${sp:.2f} +{g1*100:.0f}%+{g2*100:.0f}%+{g3*100:.0f}%"})
                        score+=35
        except: pass

        # M8 Dual Resistance
        try:
            if len(hi)>=20:
                half=len(hi)//2; pks=[]
                for pi in range(3,half-3):
                    if hi[pi]>=max(hi[max(0,pi-3):pi]) and hi[pi]>=max(hi[pi+1:pi+4]):
                        pks.append(hi[pi])
                if len(pks)>=2:
                    r1,r2=pks[-2],pks[-1]
                    if abs(r1-r2)/(max(r1,r2)+1e-10)<=0.15:
                        gain7=(float(hi[-7:].max())-float(lo[-7:].min()))/(float(lo[-7:].min())+1e-10)*100
                        if gain7>=100:
                            triggered.append({"module":"M8 Dual Resistance","score":25,"details":f"R${r1:.2f}/${r2:.2f} +{gain7:.0f}%"})
                            score+=25
        except: pass

        # M2 Engulf
        try:
            if len(vol)>=5:
                v0=float(vol[0]); v5=float(vol[:5].sum())
                if v0>=2_000_000:
                    triggered.append({"module":"M2 Engulf","score":22,"details":f"Prima bara {v0/1e6:.1f}M"}); score+=22
                elif v5>=8_000_000:
                    triggered.append({"module":"M2 Engulf(15min)","score":16,"details":f"15min {v5/1e6:.1f}M"}); score+=16
        except: pass

        if triggered:
            best=max(triggered,key=lambda x:x["score"])
            res["pattern_name"]=best["module"]; res["pattern_score"]=round(score,1); res["dt_modules"]=triggered
    except Exception as e: logger.debug(f"[Screener] patterns {ticker}: {e}")
    return res

# ── Finviz tickers ────────────────────────────────────────────────────────────
def _get_finviz_tickers() -> list:
    tickers=[]
    try:
        if os.path.exists(FINVIZ_DB):
            with sqlite3.connect(FINVIZ_DB) as conn:
                rows=conn.execute("SELECT ticker FROM finviz_symbols ORDER BY imported_at DESC LIMIT 500").fetchall()
                tickers=[r[0] for r in rows]
                if tickers: return tickers
    except: pass
    try:
        for p in [FINVIZ_CSV, os.path.join(BASE_DIR,"imports","finviz.csv")]:
            if os.path.exists(p):
                with open(p,newline="",encoding="utf-8-sig") as f:
                    for row in _csv_mod.DictReader(f):
                        t=str(row.get("Ticker") or row.get("ticker","")).strip().upper()
                        if t and t.isalpha(): tickers.append(t)
                if tickers: return tickers
    except: pass
    return tickers

_UNIVERSE = [
    "SNDL","CLOV","WKHS","NKLA","GOEV","MVIS","BNGO","OCGN","GNUS","SHIP",
    "ATER","BBIG","CRTD","MMAT","PROG","SPRT","XELA","CEI","PHUN","IDEX",
    "CIDM","VNET","INPX","TTOO","CODA","GMGI","OPTT","MFIN","JCSE","ABCL",
    "GFAI","IONQ","LAZR","LTRY","NUZE","OTRK","QMCO","SKYH","SMFL","SNPX",
    "SSNT","SURF","TPVG","TRNX","VNRX","VORB","VVOS","RKLY","KVSA","PYXS",
    "SIGA","PRTK","TTSH","VMGA","VMAR","ZEST","DWAC","LCID","RIVN","GRAB",
    "SPCE","HIMS","OPEN","LMND","SOFI","PSFE","AFRM","HOOD","RBLX","IRNT",
    "MTTR","CWAN","STEM","LIDR","GREE","BTBT","CAN","MARA","RIOT","HIVE",
    "HUT","BITF","SOS","EBON","DFNG","PAYA","SFIX","SKLZ","DKNG","PENN",
    "WISH","UWMC","APPH","THCB","MAPS","SPIR","LCID","ATVI","TTWO","ZNGA",
]

def scan_http_universe(criteria: dict, extra_tickers: list = None) -> list:
    universe = list(dict.fromkeys((extra_tickers or []) + _get_finviz_tickers() + _UNIVERSE))
    crit = _effective_criteria(criteria)
    logger.info(f"[Screener] Universe: {len(universe)} tickere")
    results = []
    stats = {
        "universe_total": len(universe),
        "missing_price": 0,
        "filtered_price": 0,
        "filtered_market_cap": 0,
        "filtered_float": 0,
        "filtered_volume": 0,
        "filtered_gain": 0,
        "passed_filters": 0,
        "errors": 0,
    }

    def _check(ticker: str):
        try:
            data = _fetch_ticker(ticker)
            price = data.get("price",0); mc = data.get("market_cap",0)
            fl    = data.get("float_shares",0); vol = data.get("volume",0)
            vr    = data.get("volume_ratio",0); pm  = data.get("premarket_gain",0)
            chg   = data.get("price_change_pct",0)
            if not price:
                stats["missing_price"] += 1
                return None
            if not (crit["price_min"]<=price<=crit["price_max"]):
                stats["filtered_price"] += 1
                return None
            if mc and not (crit["mktcap_min"]<=mc<=crit["mktcap_max"]):
                stats["filtered_market_cap"] += 1
                return None
            if fl and not (crit["float_min"]<=fl<=crit["float_max"]):
                stats["filtered_float"] += 1
                return None
            if vr < crit["volume_ratio_min"] and vol < crit["volume_min"]:
                stats["filtered_volume"] += 1
                return None
            effective_gain = pm if pm > 0 else chg
            if effective_gain < crit["premarket_gain_min"]:
                stats["filtered_gain"] += 1
                return None
            data["premarket_gain"] = effective_gain
            stats["passed_filters"] += 1
            return data
        except Exception as e:
            stats["errors"] += 1
            logger.debug(f"[Screener] check {ticker}: {e}"); return None

    with ThreadPoolExecutor(max_workers=15) as ex:
        futs = {ex.submit(_check, t): t for t in universe}
        for fut in as_completed(futs, timeout=90):
            r = fut.result()
            if r: results.append(r)
    logger.info(f"[Screener] {len(results)} candidati dupa filtre")
    stats["candidates"] = len(results)
    _diag_set({"stage": "scan_http_universe", "stats": stats})
    return results

def scan_tradingview_http(criteria: dict) -> list:
    """
    Scanare TradingView prin API HTTP direct — FARA nicio librarie extra.
    Endpoint: scanner.tradingview.com/america/scan (public, fara autentificare).
    Preia TOATE campurile relevante pentru criteriile Dan Toma M0.
    """
    if not _REQ_OK:
        _diag_set({"stage": "scan_tradingview_http", "ok": False, "error": "requests_not_available"})
        return []
    try:
        url = "https://scanner.tradingview.com/america/scan"
        headers = {
            "User-Agent":   "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
            "Content-Type": "application/json",
            "Accept":       "application/json",
            "Origin":       "https://www.tradingview.com",
            "Referer":      "https://www.tradingview.com/screener/",
        }

        # ── Filtre principale Dan Toma M0 ─────────────────────────────────
        filters = [
            # Pret $3–$20
            {"left": "close", "operation": "in_range",
             "right": [criteria["price_min"], criteria["price_max"]]},
            # Market Cap $300M–$500M
            {"left": "market_cap_basic", "operation": "in_range",
             "right": [criteria["mktcap_min"], criteria["mktcap_max"]]},
            # Volum absolut minim
            {"left": "volume", "operation": "greater",
             "right": criteria["volume_min"]},
            # Volum relativ > 3x media
            {"left": "relative_volume_10d_calc", "operation": "greater",
             "right": criteria["volume_ratio_min"]},
            # Doar actiuni ordinare US
            {"left": "type",    "operation": "equal",    "right": "stock"},
            {"left": "subtype", "operation": "in_range", "right": ["common", ""]},
            # Float 3M–20M shares
            {"left": "float_shares_outstanding", "operation": "in_range",
             "right": [criteria["float_min"], criteria["float_max"]]},
        ]

        # Pre-market gain > 20% (doar in orele de pre-market)
        # In sesiunea normala: schimbare zilnica > pragul relaxat
        if _is_premarket_hours():
            filters.append({
                "left": "pre_change", "operation": "greater",
                "right": criteria.get("premarket_gain_min", 20),
            })
        else:
            filters.append({
                "left": "change", "operation": "greater",
                "right": criteria.get("premarket_gain_min", 5),
            })

        # ── Toate coloanele relevante Dan Toma ────────────────────────────
        columns = [
            # Identificare
            "name", "description", "exchange", "sector", "industry",
            # Pret si miscare
            "close", "open", "high", "low",
            "change", "change_abs",
            "gap",                          # Gap % fata de close anterior — M5
            # Pre-market ← CRITIC Dan Toma M0
            "pre_change", "pre_change_abs",
            "premarket_volume",
            # Volum
            "volume", "average_volume_10d_calc",
            "relative_volume_10d_calc",
            # Capitalizare + float ← CRITIC Dan Toma M0
            "market_cap_basic",
            "float_shares_outstanding",
            "shares_outstanding",
            # Indicatori tehnici
            "RSI", "RSI[1]",
            "MACD.macd", "MACD.signal", "MACD.hist",
            "Stoch.K", "Stoch.D",
            "BB.upper", "BB.lower", "BB.basis",
            "ATR",
            # Moving averages (utile pentru trend + suport/rezistenta)
            "SMA20", "SMA50", "SMA200",
            "EMA20", "EMA50",
            # 52w High/Low ← Near 52w High pattern
            "High.All", "Low.All",
            # Short data
            "short_ratio", "short_interest",
            # Performanta
            "Perf.1M", "Perf.3M",
        ]

        payload = {
            "filter":  filters,
            "filter2": {
                "operator": "and",
                "operands": [{"operation": {"operator": "or", "operands": [
                    {"expression": {"left": "exchange", "operation": "equal", "right": "NASDAQ"}},
                    {"expression": {"left": "exchange", "operation": "equal", "right": "NYSE"}},
                    {"expression": {"left": "exchange", "operation": "equal", "right": "AMEX"}},
                ]}}],
            },
            "options": {"lang": "en"},
            "symbols": {"query": {"types": []}, "tickers": []},
            "columns": columns,
            "sort":    {"sortBy": "relative_volume_10d_calc", "sortOrder": "desc"},
            "range":   [0, min(criteria.get("max_results", 50) * 3, 200)],
        }

        r = _req.post(url, json=payload, headers=headers, timeout=20)
        if r.status_code != 200:
            logger.warning(f"[Screener] TV HTTP {r.status_code}: {r.text[:200]}")
            _diag_set({"stage": "scan_tradingview_http", "ok": False, "http_status": r.status_code})
            return []

        data  = r.json()
        total = data.get("totalCount", 0)
        rows  = data.get("data", [])
        logger.info(f"[Screener] TradingView HTTP: {total} total pe bursa, {len(rows)} returnate")

        results = []
        for row in rows:
            try:
                d = row.get("d", [])
                v = dict(zip(columns, d + [None] * max(0, len(columns) - len(d))))

                ticker = str(v.get("name") or "").upper().strip()
                price  = float(v.get("close") or 0)
                if not ticker or not price:
                    continue

                # Pre-market gain sau change intraday
                pre_chg = float(v.get("pre_change") or 0)
                chg     = float(v.get("change") or 0)
                pm_gain = pre_chg if pre_chg != 0 else chg

                results.append({
                    # Baza
                    "ticker":           ticker,
                    "company":          str(v.get("description") or ticker),
                    "exchange":         str(v.get("exchange") or ""),
                    "sector":           str(v.get("sector") or ""),
                    "industry":         str(v.get("industry") or ""),
                    # Pret
                    "price":            round(price, 4),
                    "open":             float(v.get("open") or 0),
                    "high":             float(v.get("high") or 0),
                    "low":              float(v.get("low") or 0),
                    "price_change_pct": round(chg, 2),
                    "gap_pct":          round(float(v.get("gap") or 0), 2),
                    # Pre-market ← Dan Toma M0
                    "premarket_gain":   round(pm_gain, 2),
                    "premarket_volume": int(v.get("premarket_volume") or 0),
                    # Volum
                    "volume":           int(v.get("volume") or 0),
                    "avg_volume":       int(v.get("average_volume_10d_calc") or 1),
                    "volume_ratio":     round(float(v.get("relative_volume_10d_calc") or 0), 2),
                    # Market cap + float ← Dan Toma M0
                    "market_cap":       float(v.get("market_cap_basic") or 0),
                    "float_shares":     float(v.get("float_shares_outstanding") or 0),
                    "shares_outstanding": float(v.get("shares_outstanding") or 0),
                    # Indicatori tehnici
                    "rsi_14":           round(float(v.get("RSI") or 50), 1),
                    "rsi_prev":         round(float(v.get("RSI[1]") or 50), 1),
                    "macd":             float(v.get("MACD.macd") or 0),
                    "macd_signal":      float(v.get("MACD.signal") or 0),
                    "macd_hist":        float(v.get("MACD.hist") or 0),
                    "stoch_k":          float(v.get("Stoch.K") or 50),
                    "stoch_d":          float(v.get("Stoch.D") or 50),
                    "bb_upper":         float(v.get("BB.upper") or 0),
                    "bb_lower":         float(v.get("BB.lower") or 0),
                    "bb_basis":         float(v.get("BB.basis") or 0),
                    "atr":              float(v.get("ATR") or 0),
                    # Moving averages
                    "sma20":            float(v.get("SMA20") or 0),
                    "sma50":            float(v.get("SMA50") or 0),
                    "sma200":           float(v.get("SMA200") or 0),
                    "ema20":            float(v.get("EMA20") or 0),
                    "ema50":            float(v.get("EMA50") or 0),
                    # 52w
                    "high_52w":         float(v.get("High.All") or 0),
                    "low_52w":          float(v.get("Low.All") or 0),
                    # Short data
                    "short_ratio":      float(v.get("short_ratio") or 0),
                    "short_interest":   float(v.get("short_interest") or 0),
                    # Performanta
                    "perf_1m":          float(v.get("Perf.1M") or 0),
                    "perf_3m":          float(v.get("Perf.3M") or 0),
                    "source":           "tv_http",
                })
            except Exception as e:
                logger.debug(f"[Screener] TV row: {e}")
                continue

        logger.info(f"[Screener] TV HTTP: {len(results)} candidati valizi")
        _diag_set({
            "stage": "scan_tradingview_http",
            "ok": True,
            "tv_total": total,
            "tv_rows": len(rows),
            "valid_results": len(results),
        })
        return results

    except Exception as e:
        logger.error(f"[Screener] TV HTTP eroare: {e}")
        _diag_set({"stage": "scan_tradingview_http", "ok": False, "error": str(e)})
        return []


def scan_tradingview(criteria: dict) -> list:
    """Wrapper — incearca libraria tradingview-screener, fallback la HTTP direct."""
    # Incearca mai intai libraria (daca e instalata)
    if _TV_OK:
        try:
            q = (Query().select("name","close","change","pre_change","volume",
                    "average_volume_10d_calc","market_cap_basic",
                    "float_shares_outstanding","relative_volume_10d_calc",
                    "RSI","exchange","description","sector")
                 .where(
                    Column("close").between(criteria["price_min"],criteria["price_max"]),
                    Column("market_cap_basic").between(max(criteria["mktcap_min"], 50_000_000), criteria["mktcap_max"]),
                    Column("volume")>criteria["volume_min"],
                    Column("relative_volume_10d_calc")>criteria["volume_ratio_min"],
                    Column("type")=="stock",
                    Column("exchange").isin(criteria["exchanges"]))
                 .order_by("relative_volume_10d_calc",ascending=False)
                 .limit(criteria["max_results"]*3))
            _, df = q.get_scanner_data()
            results = []
            for _, row in df.iterrows():
                results.append({
                    "ticker":str(row.get("name","")).upper(),
                    "price":round(float(row.get("close",0) or 0),4),
                    "price_change_pct":round(float(row.get("change",0) or 0),2),
                    "premarket_gain":round(float(row.get("pre_change",0) or 0),2),
                    "volume":int(row.get("volume",0) or 0),
                    "avg_volume":int(row.get("average_volume_10d_calc",1) or 1),
                    "volume_ratio":round(float(row.get("relative_volume_10d_calc",0) or 0),2),
                    "market_cap":float(row.get("market_cap_basic",0) or 0),
                    "float_shares":float(row.get("float_shares_outstanding",0) or 0),
                    "rsi_14":round(float(row.get("RSI",50) or 50),1),
                    "company":str(row.get("description","")),
                    "sector":str(row.get("sector","")),
                    "source":"tv_lib"})
            logger.info(f"[Screener] TV librarie: {len(results)} candidati")
            return results
        except Exception as e:
            logger.warning(f"[Screener] TV librarie esuat ({e}), fallback HTTP...")

    # Fallback: API HTTP direct (fara nicio instalare extra)
    return scan_tradingview_http(criteria)


# ── Yahoo Finance Predefined Screeners ───────────────────────────────────────
# day_gainers, most_actives, aggressive_small_caps — gratuit, fara API key
_YF_SCREENER_IDS = ["day_gainers", "most_actives", "aggressive_small_caps"]

def scan_yfinance_predefined(criteria: dict) -> list:
    """
    Scanare via Yahoo Finance Predefined Screeners (gratuit, fara API key).
    Combina day_gainers + most_actives + aggressive_small_caps.
    Filtreaza pe criteriile Dan Toma M0 (pret, cap, volum, gain).
    """
    if not _REQ_OK:
        return []
    crit    = _effective_criteria(criteria)
    results = {}   # ticker -> dict (dedup cross-screener)
    for scr_id in _YF_SCREENER_IDS:
        try:
            url = (
                "https://query1.finance.yahoo.com/v1/finance/screener/predefined/saved"
                f"?formatted=false&scrIds={scr_id}&count=30&region=US&lang=en-US"
            )
            r = _req.get(url, headers=_YF_HDR, timeout=15)
            if r.status_code != 200:
                logger.debug(f"[Screener] YF {scr_id}: HTTP {r.status_code}")
                continue
            quotes = (r.json()
                      .get("finance", {})
                      .get("result", [{}])[0]
                      .get("quotes", []))
            for q in quotes:
                ticker = str(q.get("symbol") or "").upper().strip()
                if not ticker or not ticker.isalpha():
                    continue
                price = float(q.get("regularMarketPrice") or 0)
                prev  = float(q.get("regularMarketPreviousClose") or price)
                vol   = int(q.get("regularMarketVolume") or 0)
                avg_v = int(q.get("averageDailyVolume3Month") or
                            q.get("averageDailyVolume10Day") or 1)
                mc    = float(q.get("marketCap") or 0)
                fl    = float(q.get("floatShares") or 0)
                chg   = float(q.get("regularMarketChangePercent") or 0)
                pre_p = float(q.get("preMarketPrice") or 0)
                pm    = round((pre_p / max(prev, 1e-10) - 1) * 100, 2) if pre_p else 0.0
                if not price:
                    continue
                if not (crit["price_min"] <= price <= crit["price_max"]):
                    continue
                if mc and not (crit["mktcap_min"] <= mc <= crit["mktcap_max"]):
                    continue
                vr           = round(vol / max(avg_v, 1), 2)
                effective_gn = pm if pm > 0 else chg
                if effective_gn < crit.get("premarket_gain_min", 5):
                    continue
                if ticker not in results:
                    results[ticker] = {
                        "ticker":           ticker,
                        "company":          str(q.get("shortName") or q.get("longName") or ticker),
                        "exchange":         str(q.get("fullExchangeName") or ""),
                        "price":            round(price, 4),
                        "price_change_pct": round(chg, 2),
                        "premarket_gain":   effective_gn,
                        "volume":           vol,
                        "avg_volume":       avg_v,
                        "volume_ratio":     vr,
                        "market_cap":       mc,
                        "float_shares":     fl,
                        "rsi_14":           None,
                        "source":           f"yf_{scr_id}",
                    }
        except Exception as e:
            logger.debug(f"[Screener] YF predefined {scr_id}: {e}")
    out = list(results.values())
    logger.info(f"[Screener] YF Predefined: {len(out)} candidati "
                f"({','.join(_YF_SCREENER_IDS)})")
    return out


# ── Finviz HTTP Screener ──────────────────────────────────────────────────────
def scan_finviz_http(criteria: dict) -> list:
    """
    Scanare via Finviz Screener (HTTP direct, gratuit, fara API key).
    Preia top gainers / high volume din interfata publica Finviz.
    Extrage tickere din HTML + date de baza via Finviz URL params.
    """
    if not _REQ_OK:
        return []
    import re as _re
    crit    = _effective_criteria(criteria)
    results = {}
    try:
        price_min = max(1, int(crit.get("price_min", 2)))
        price_max = min(500, int(crit.get("price_max", 20)))
        vol_k     = max(50, int(crit.get("volume_min", 50_000) // 1000))
        filters   = [
            f"sh_price_o{price_min}",
            f"sh_price_u{price_max}",
            f"sh_avgvol_o{vol_k}",
            "sh_float_u50",
            "cap_smallover",
            "geo_usa",
        ]
        if _is_premarket_hours():
            filters.append("ta_change_u10")
        else:
            filters.append("ta_change_u5")
        url = (
            "https://finviz.com/screener.ashx?v=111"
            f"&f={','.join(filters)}"
            "&o=-change&r=1"
        )
        hdrs = {
            "User-Agent": ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                           "AppleWebKit/537.36 (KHTML, like Gecko) "
                           "Chrome/120.0.0.0 Safari/537.36"),
            "Accept":  "text/html,application/xhtml+xml",
            "Referer": "https://finviz.com/",
        }
        r = _req.get(url, headers=hdrs, timeout=20)
        if r.status_code != 200:
            logger.debug(f"[Screener] Finviz HTTP {r.status_code}")
            return []
        html = r.text
        # Extrage tickere (link-uri quote.ashx?t=TICKER)
        tickers_found = list(dict.fromkeys(
            _re.findall(r'quote\.ashx\?t=([A-Z]{1,6})"', html)
        ))
        # Extrage pret+change din text scaner (cautare simpla in HTML)
        parsed = {}
        rows = _re.findall(
            r'quote\.ashx\?t=([A-Z]{1,6})"[^>]*>[^<]*</a>'
            r'.{10,400}?'                          # skip cols
            r'<td[^>]*>\$([\d.]+)</td>'            # price
            r'\s*<td[^>]*>([+-][\d.]+)%</td>'     # change
            r'\s*<td[^>]*>([\d,]+)</td>',          # volume
            html, _re.DOTALL
        )
        for m in rows:
            try:
                tk  = m[0].upper()
                pr  = float(m[1])
                chg = float(m[2])
                vol = int(m[3].replace(",", ""))
                parsed[tk] = {"price": pr, "price_change_pct": chg, "volume": vol}
            except:
                pass
        for tk in tickers_found[:50]:
            if tk in results:
                continue
            base  = parsed.get(tk, {})
            price = base.get("price", 0.0)
            chg   = base.get("price_change_pct", 0.0)
            vol   = base.get("volume", 0)
            if not price:
                continue
            if not (crit["price_min"] <= price <= crit["price_max"]):
                continue
            results[tk] = {
                "ticker":           tk,
                "company":          tk,
                "exchange":         "",
                "price":            round(price, 4),
                "price_change_pct": round(chg, 2),
                "premarket_gain":   round(chg, 2),
                "volume":           vol,
                "avg_volume":       1,
                "volume_ratio":     0.0,
                "market_cap":       0.0,
                "float_shares":     0.0,
                "rsi_14":           None,
                "source":           "finviz",
            }
    except Exception as e:
        logger.warning(f"[Screener] Finviz HTTP eroare: {e}")
    out = list(results.values())
    logger.info(f"[Screener] Finviz: {len(out)} candidati")
    return out


# ── Databento Real-time Scanner (optional — pip install databento) ────────────
_DB_OK = False
try:
    import databento as _databento  # noqa
    _DB_OK = True
except ImportError:
    _databento = None

def scan_databento(criteria: dict) -> list:
    """
    Scanare real-time via Databento — acoperire completa US equities (~9000 simboluri).
    Necesita: pip install databento + DATABENTO_KEY in .env sau config.json.
    Detecteaza miscari de pret > threshold% fata de close anterior.
    Sub-millisecunda latenta cu feed DBEQ.BASIC.
    """
    if not _DB_OK:
        logger.debug("[Screener] Databento: pip install databento (neinstalat)")
        return []
    api_key = os.environ.get("DATABENTO_KEY", "")
    if not api_key:
        try:
            with open(os.path.join(BASE_DIR, "config.json"), encoding="utf-8") as _f:
                _cfg = json.load(_f)
            api_key = (_cfg.get("databento_key") or _cfg.get("DATABENTO_KEY") or "")
        except:
            pass
    if not api_key:
        logger.debug("[Screener] Databento: DATABENTO_KEY lipsa in .env/config.json")
        return []
    crit      = _effective_criteria(criteria)
    results   = {}
    threshold = crit.get("premarket_gain_min", 5.0)
    try:
        from datetime import date, timedelta
        client  = _databento.Historical(key=api_key)
        today   = date.today()
        data    = client.timeseries.get_range(
            dataset = "DBEQ.BASIC",
            schema  = "ohlcv-1d",
            start   = str(today),
            end     = str(today + timedelta(days=1)),
            limit   = 1000,
        )
        try:
            df = data.to_df()
        except:
            df = None
        if df is None or (hasattr(df, "empty") and df.empty):
            logger.info("[Screener] Databento: date goale pentru ziua curenta")
            return []
        for _, row in df.iterrows():
            try:
                ticker = str(getattr(row, "symbol", "") or "").upper().strip()
                if not ticker or not ticker.isalpha():
                    continue
                close_curr = float(row.get("close") or 0)
                open_curr  = float(row.get("open")  or close_curr)
                vol        = int(row.get("volume")   or 0)
                hi         = float(row.get("high")   or 0)
                lo         = float(row.get("low")    or 0)
                if not close_curr:
                    continue
                chg_pct = ((close_curr - open_curr) / max(open_curr, 1e-10)) * 100
                if abs(chg_pct) < threshold:
                    continue
                if not (crit["price_min"] <= close_curr <= crit["price_max"]):
                    continue
                if vol < crit.get("volume_min", 50_000):
                    continue
                if ticker not in results:
                    results[ticker] = {
                        "ticker":           ticker,
                        "company":          ticker,
                        "exchange":         "",
                        "price":            round(close_curr, 4),
                        "high":             round(hi, 4),
                        "low":              round(lo, 4),
                        "price_change_pct": round(chg_pct, 2),
                        "premarket_gain":   round(chg_pct, 2),
                        "volume":           vol,
                        "avg_volume":       1,
                        "volume_ratio":     0.0,
                        "market_cap":       0.0,
                        "float_shares":     0.0,
                        "rsi_14":           None,
                        "source":           "databento",
                    }
            except Exception as _re:
                logger.debug(f"[Screener] Databento row: {_re}")
        out = list(results.values())
        logger.info(f"[Screener] Databento: {len(out)} candidati "
                    f"(threshold={threshold}%)")
        return out
    except Exception as e:
        logger.warning(f"[Screener] Databento eroare: {e}")
        return []


# ── Alpaca Markets Scanner (optional — pip install alpaca-py) ─────────────────
_ALPACA_OK = False
try:
    from alpaca.data import StockHistoricalDataClient as _AlpacaClient   # noqa
    from alpaca.data.requests import StockSnapshotRequest as _AlpacaSnap  # noqa
    _ALPACA_OK = True
except ImportError:
    _AlpacaClient = _AlpacaSnap = None

def scan_alpaca_movers(criteria: dict) -> list:
    """
    Scanare via Alpaca Markets Data API — snapshots pentru universul predefinit.
    Necesita: pip install alpaca-py + ALPACA_KEY + ALPACA_SECRET in .env / config.json.
    Plan FREE Alpaca da acces la date delayed 15min.
    Plan Paper / Broker = date real-time.
    """
    if not _ALPACA_OK:
        logger.debug("[Screener] Alpaca: pip install alpaca-py (neinstalat)")
        return []
    api_key = os.environ.get("ALPACA_KEY", "")
    api_sec = os.environ.get("ALPACA_SECRET", "")
    if not api_key or not api_sec:
        try:
            with open(os.path.join(BASE_DIR, "config.json"), encoding="utf-8") as _f:
                _cfg = json.load(_f)
            api_key = api_key or _cfg.get("alpaca_key") or _cfg.get("ALPACA_KEY") or ""
            api_sec = api_sec or _cfg.get("alpaca_secret") or _cfg.get("ALPACA_SECRET") or ""
        except:
            pass
    if not api_key or not api_sec:
        logger.debug("[Screener] Alpaca: credentiale lipsa in .env/config.json")
        return []
    crit    = _effective_criteria(criteria)
    results = {}
    try:
        client  = _AlpacaClient(api_key=api_key, secret_key=api_sec)
        tickers = list(dict.fromkeys(
            _get_finviz_tickers()[:60] + _UNIVERSE[:80]
        ))[:200]
        req   = _AlpacaSnap(symbol_or_symbols=tickers)
        snaps = client.get_stock_snapshot(req)
        for ticker, snap in snaps.items():
            try:
                ticker = ticker.upper()
                daily  = snap.daily_bar
                prev   = snap.previous_daily_bar
                latest = snap.latest_trade
                price  = float(getattr(daily,  "close",  0) or
                               getattr(latest, "price",  0) or 0)
                prev_c = float(getattr(prev,   "close",  price) or price)
                vol    = int(getattr(daily,  "volume", 0) or 0)
                hi     = float(getattr(daily, "high",   0) or 0)
                lo     = float(getattr(daily, "low",    0) or 0)
                if not price:
                    continue
                chg_pct = ((price - prev_c) / max(prev_c, 1e-10)) * 100
                if not (crit["price_min"] <= price <= crit["price_max"]):
                    continue
                if vol < crit.get("volume_min", 50_000) // 2:
                    continue
                if chg_pct < crit.get("premarket_gain_min", 5.0):
                    continue
                if ticker not in results:
                    results[ticker] = {
                        "ticker":           ticker,
                        "company":          ticker,
                        "exchange":         "",
                        "price":            round(price, 4),
                        "high":             round(hi, 4),
                        "low":              round(lo, 4),
                        "price_change_pct": round(chg_pct, 2),
                        "premarket_gain":   round(chg_pct, 2),
                        "volume":           vol,
                        "avg_volume":       1,
                        "volume_ratio":     0.0,
                        "market_cap":       0.0,
                        "float_shares":     0.0,
                        "rsi_14":           None,
                        "source":           "alpaca",
                    }
            except Exception as _se:
                logger.debug(f"[Screener] Alpaca snap {ticker}: {_se}")
        out = list(results.values())
        logger.info(f"[Screener] Alpaca: {len(out)} candidati din {len(tickers)} simboluri")
        return out
    except Exception as e:
        logger.warning(f"[Screener] Alpaca eroare: {e}")
        return []


# ── Registry surse scanare ────────────────────────────────────────────────────
# Fiecare sursa are: fn (callable), name (display), prio (ordine fallback), enabled
def _scan_finviz_api(criteria: dict) -> list:
    """Wrapper Finviz Elite API — prioritate maxima cand cheia e configurata."""
    try:
        import json as _j, os as _o
        cfg_path = _o.path.join(BASE_DIR, "config.json")
        fv_key   = ""
        if _o.path.exists(cfg_path):
            fv_key = _j.load(open(cfg_path)).get("finviz_api_key","").strip()
        if not fv_key:
            return []  # fara cheie → foloseste scan_finviz_http
        from finviz_scraper import get_api_client, _criteria_filters_with_change
        cli = get_api_client({"finviz_api_key": fv_key})
        if not cli:
            return []
        pg      = float(criteria.get("premarket_gain_min", 15))
        filters = _criteria_filters_with_change(criteria, pg)
        raw     = cli.screener_full(filters=filters, sort="-change", limit=80)
        if not raw:
            raw = cli.screener(filters=filters, sort="-change", limit=80)
        # Normalizeaza la formatul intern
        results = []
        for r in (raw or []):
            if not r.get("ticker"): continue
            price = float(r.get("price") or 0)
            if not price: continue
            results.append({
                "ticker":           r["ticker"],
                "price":            price,
                "price_change_pct": float(r.get("change_pct") or 0),
                "premarket_gain":   float(r.get("change_pct") or 0),
                "volume":           int(r.get("volume") or 0),
                "avg_volume":       int(r.get("avg_volume") or 1),
                "volume_ratio":     float(r.get("rel_volume") or 0),
                "market_cap":       float(r.get("market_cap") or 0),
                "float_shares":     0,
                "rsi_14":           r.get("rsi14"),
                "short_float":      r.get("short_float"),
                "target_price":     r.get("target_price"),
                "source":           "finviz_api",
            })
        logger.info(f"[Screener] Finviz Elite API: {len(results)} candidati")
        return results
    except Exception as e:
        logger.debug(f"[Screener] Finviz API scan: {e}")
        return []


def _scan_tv_elite(criteria: dict) -> list:
    """Wrapper TradingView Scanner API — fetches cu criteriile utilizatorului."""
    try:
        from tradingview import tv_scan
        pg      = float(criteria.get("premarket_gain_min", 15))
        p_min   = float(criteria.get("price_min", 2))
        p_max   = float(criteria.get("price_max", 15))
        vol_min = int(criteria.get("volume_min", 1_000_000))
        tv_filters = [
            {"left": "close",                    "operation": "greater", "right": p_min},
            {"left": "close",                    "operation": "less",    "right": p_max},
            {"left": "relative_volume_10d_calc", "operation": "greater", "right": 1.5},
            {"left": "volume",                   "operation": "greater", "right": vol_min},
        ]
        if pg >= 10:
            tv_filters.append({"left": "change", "operation": "greater", "right": pg * 0.5})
        raw = tv_scan(market="america", filters=tv_filters,
                      sort_by="relative_volume_10d_calc", sort_order="desc", limit=60)
        results = []
        for r in (raw or []):
            if not r.get("ticker"): continue
            price = float(r.get("price") or 0)
            if not price: continue
            results.append({
                "ticker":           r["ticker"],
                "price":            price,
                "price_change_pct": float(r.get("change_pct") or 0),
                "premarket_gain":   float(r.get("change_pct") or 0),
                "volume":           int(r.get("volume") or 0),
                "volume_ratio":     float(r.get("rel_volume") or r.get("relative_volume_10d_calc") or 1),
                "rsi_14":           r.get("rsi"),
                "macd":             r.get("macd_macd"),
                "macd_signal":      r.get("macd_signal"),
                "bb_upper":         r.get("BB.upper"),
                "recommend":        r.get("recommend"),
                "source":           "tv_scanner",
            })
        logger.info(f"[Screener] TV Scanner API: {len(results)} candidati")
        return results
    except Exception as e:
        logger.debug(f"[Screener] TV scan: {e}")
        return []


SCAN_SOURCES: dict = {
    "finviz_api": {
        "fn":      lambda c: _scan_finviz_api(c),
        "name":    "Finviz Elite API (CSV 65 col)",
        "prio":    1,
        "enabled": True,  # activ daca cheia e setata, altfel returneaza []
    },
    "tv_scanner": {
        "fn":      lambda c: _scan_tv_elite(c),
        "name":    "TradingView Scanner API",
        "prio":    2,
        "enabled": _REQ_OK,
    },
    "tradingview": {
        "fn":      lambda c: scan_tradingview(c),
        "name":    "TradingView (lib+HTTP)",
        "prio":    3,
        "enabled": True,
    },
    "yf_predefined": {
        "fn":      lambda c: scan_yfinance_predefined(c),
        "name":    "Yahoo Finance Predefined",
        "prio":    4,
        "enabled": _REQ_OK,
    },
    "finviz": {
        "fn":      lambda c: scan_finviz_http(c),
        "name":    "Finviz HTTP (fallback)",
        "prio":    5,
        "enabled": _REQ_OK,
    },
    "databento": {
        "fn":      lambda c: scan_databento(c),
        "name":    "Databento Real-time",
        "prio":    4,
        "enabled": _DB_OK,              # necesita pip install databento + API key
    },
    "alpaca": {
        "fn":      lambda c: scan_alpaca_movers(c),
        "name":    "Alpaca Markets",
        "prio":    5,
        "enabled": _ALPACA_OK,          # necesita pip install alpaca-py + credentiale
    },
}

def get_scan_sources_status() -> dict:
    """Returneaza statusul tuturor surselor de scanare (pentru API + diagnosticare)."""
    return {
        name: {
            "name":      src["name"],
            "enabled":   src["enabled"],
            "prio":      src["prio"],
            "available": src["enabled"],
        }
        for name, src in SCAN_SOURCES.items()
    }


def run_full_scan(criteria: dict = None, extra_tickers: list = None, on_result=None) -> list:
    crit = {**DEFAULT_CRITERIA, **(criteria or {})}
    t0   = time.time()
    eff  = _effective_criteria(crit)

    # ── Rulare CONCOMITENTA pe TOATE platformele active ───────────────────────
    active = {
        name: src for name, src in SCAN_SOURCES.items()
        if src["enabled"]
    }
    logger.info(f"[Screener] Scan concomitent — {len(active)} surse: "
                f"{', '.join(active.keys())}")

    # Dict deduplicat: ticker (uppercase) → cel mai bun dict
    all_candidates: dict = {}   # ticker → dict
    source_stats:   dict = {}   # source_name → count
    # Lock pentru acces thread-safe la all_candidates cand futures se consuma
    _cand_lock = threading.Lock()

    def _run_src(src_name: str, src: dict):
        """Rulează o sursă și returnează (src_name, lista_rezultate)."""
        try:
            res = src["fn"](eff)
            return src_name, (res or [])
        except Exception as _e:
            logger.warning(f"[Screener] Sursa {src_name} eroare: {_e}")
            return src_name, []

    def _merge_candidate(tk: str, r: dict, src_name: str):
        """
        Adaugă/îmbină ticker-ul în all_candidates fără dubluri.
        Thread-safe prin _cand_lock (apelat din bucla principală).
        """
        # Normalizare ticker
        tk = tk.upper().strip()
        if not tk or not tk.replace(".", "").replace("-", "").isalnum():
            return
        if tk not in all_candidates:
            all_candidates[tk] = dict(r)
            all_candidates[tk]["ticker"] = tk  # garantează uppercase
        else:
            existing = all_candidates[tk]
            prev_src = existing.get("source", "")
            # Adaugă sursa dacă nu e deja menționată
            if src_name and src_name not in prev_src:
                existing["source"] = f"{prev_src},{src_name}" if prev_src else src_name
            # Merge valori: suprascriem cu non-zero din sursa nouă
            for k, v in r.items():
                if k in ("source", "ticker"):
                    continue
                if v and not existing.get(k):
                    existing[k] = v
                elif k in ("volume", "volume_ratio") and isinstance(v, (int, float)):
                    if (v or 0) > (existing.get(k) or 0):
                        existing[k] = v
                elif k in ("price", "premarket_gain", "price_change_pct") and isinstance(v, (int, float)):
                    if (v or 0) > 0 and not (existing.get(k) or 0) > 0:
                        existing[k] = v

    # Lansăm TOATE sursele simultan (concomitent) cu un thread per sursă
    with ThreadPoolExecutor(
        max_workers=max(len(active), 1),
        thread_name_prefix="scan_src"
    ) as ex:
        futs = {ex.submit(_run_src, name, src): name for name, src in active.items()}
        for fut in as_completed(futs, timeout=65):
            try:
                src_name, src_results = fut.result()
            except Exception as fe:
                logger.warning(f"[Screener] Future error: {fe}")
                continue
            source_stats[src_name] = len(src_results)
            # Deduplicare cu lock (bucla rulează în thread principal)
            with _cand_lock:
                for r in src_results:
                    tk = str(r.get("ticker", "")).upper().strip()
                    if tk:
                        _merge_candidate(tk, r, src_name)

    candidates = list(all_candidates.values())
    # Deduplicare finală de siguranță (în caz de race condition rezidual)
    seen: set = set()
    deduped = []
    for c in candidates:
        tk = str(c.get("ticker", "")).upper().strip()
        if tk and tk not in seen:
            seen.add(tk)
            deduped.append(c)
    candidates = deduped

    logger.info(f"[Screener] Surse: {source_stats} → {len(candidates)} candidati unici (fara duplicate)")

    # ── Fallback: HTTP Universe daca TOATE sursele primare au esuat ──────────
    if not candidates:
        logger.info("[Screener] Toate sursele au esuat → HTTP Universe fallback")
        candidates = scan_http_universe(crit, extra_tickers=extra_tickers)
        source_stats["universe_fallback"] = len(candidates)

    # ── Extra tickers manuali (watchlist sau comanda Telegram) ───────────────
    if extra_tickers:
        existing_set = {r["ticker"] for r in candidates}
        for t in extra_tickers:
            t = t.upper().strip()
            if t and t not in existing_set:
                data = _fetch_ticker(t)
                if data.get("price", 0) > 0:
                    candidates.append({**data, "source": "manual"})
                    existing_set.add(t)

    if not candidates:
        logger.info("[Screener] Niciun candidat dupa toate sursele")
        _diag_set({
            "stage":        "run_full_scan",
            "ok":           False,
            "source_stats": source_stats,
            "criteria":     eff,
            "candidates":   0,
            "final":        0,
        })
        return []

    logger.info(f"[Screener] {len(candidates)} candidati unici → enrichment + patterns...")
    final = []
    def _process(r: dict):
        tk = r.get("ticker","")
        if not tk: return None
        try:
            src = r.get("source","")

            # RSI: deja disponibil din TV, altfel calculeaza din OHLCV
            if not r.get("rsi_14"):
                r["rsi_14"] = _rsi_http(tk)

            # Pattern detection din OHLCV (descarca date 3 luni)
            # Daca vine din TV avem deja RSI, MACD, Stoch, BB, gap — imbogatim
            pat = _patterns(tk)

            # Adauga pattern-uri suplimentare bazate pe datele TV deja disponibile
            tv_modules = []
            tv_score   = 0.0

            rsi_v = float(r.get("rsi_14") or 50)
            macd  = float(r.get("macd") or 0)
            macd_sig = float(r.get("macd_signal") or 0)
            stoch_k  = float(r.get("stoch_k") or 50)
            gap      = float(r.get("gap_pct") or 0)
            price    = float(r.get("price") or 0)
            high52w  = float(r.get("high_52w") or 0)
            low52w   = float(r.get("low_52w") or 0)
            sma20    = float(r.get("sma20") or 0)
            sma50    = float(r.get("sma50") or 0)
            bb_upper = float(r.get("bb_upper") or 0)
            short_i  = float(r.get("short_interest") or 0)
            perf1m   = float(r.get("perf_1m") or 0)

            # Bonus RSI overbought din TV (mai precis decat calculat manual)
            if rsi_v >= 75:
                tv_modules.append({"module":"RSI OB (TV)", "score":18,
                    "details":f"RSI={rsi_v:.1f} ≥ 75 (confirmat TV)"})
                tv_score += 18
            elif rsi_v >= 70:
                tv_modules.append({"module":"RSI OB (TV)", "score":12,
                    "details":f"RSI={rsi_v:.1f} ≥ 70"})
                tv_score += 12

            # Stochastic overbought → short
            if stoch_k >= 80:
                tv_modules.append({"module":"Stoch OB", "score":8,
                    "details":f"Stoch K={stoch_k:.1f} ≥ 80"})
                tv_score += 8

            # MACD bearish crossover
            if macd < macd_sig and macd < 0:
                tv_modules.append({"module":"MACD Bearish", "score":10,
                    "details":f"MACD={macd:.3f} < Signal={macd_sig:.3f}"})
                tv_score += 10

            # Gap positiv mare → M5 Gap & Go (din TV, mai precis)
            if gap >= 50:
                tv_modules.append({"module":"M5 Gap & Go (TV)", "score":30,
                    "details":f"Gap +{gap:.1f}% (confirmat TV)"})
                tv_score += 30
            elif gap >= 20:
                tv_modules.append({"module":"Gap semnificativ", "score":15,
                    "details":f"Gap +{gap:.1f}%"})
                tv_score += 15

            # Near 52w High → potential short
            if high52w and price:
                dist = (high52w - price) / high52w * 100
                if dist <= 3:
                    tv_modules.append({"module":"Near 52w High (TV)", "score":12,
                        "details":f"La {dist:.1f}% de max ${high52w:.2f}"})
                    tv_score += 12

            # Pret sub SMA20 dupa crestere — semnal bearish
            if sma20 and price > sma20 * 1.30:
                tv_modules.append({"module":"Supraextins vs SMA20", "score":10,
                    "details":f"Pret cu {((price/sma20)-1)*100:.0f}% peste SMA20"})
                tv_score += 10

            # Pret sub BB upper → la limita superioara
            if bb_upper and price >= bb_upper * 0.98:
                tv_modules.append({"module":"BB Upper Touch", "score":8,
                    "details":f"Pret ${price:.2f} ≈ BB Upper ${bb_upper:.2f}"})
                tv_score += 8

            # Short interest ridicat → risc squeeze (atentie la short)
            if short_i >= 20:
                tv_modules.append({"module":"Short Squeeze Risk", "score":-5,
                    "details":f"Short interest {short_i:.1f}% — risc squeeze"})
                tv_score -= 5

            # Performanta 1 luna parabolica (M6)
            if perf1m >= 200:
                tv_modules.append({"module":"M6 Perf 1M Parabolic", "score":25,
                    "details":f"Crestere {perf1m:.0f}% in 1 luna"})
                tv_score += 25
            elif perf1m >= 100:
                tv_modules.append({"module":"M6 Perf 1M", "score":15,
                    "details":f"Crestere {perf1m:.0f}% in 1 luna"})
                tv_score += 15

            # Combina modulele OHLCV + modulele TV
            all_modules = (pat.get("dt_modules") or []) + tv_modules
            combined_score = (pat.get("pattern_score") or 0) + tv_score

            if all_modules:
                best = max(all_modules, key=lambda x: x["score"])
                r["pattern_name"]  = best["module"]
                r["pattern_score"] = round(combined_score, 1)
                r["dt_modules"]    = all_modules
            else:
                r.update(pat)

            # ── Scoring compozit final ─────────────────────────────────────
            pg    = r.get("premarket_gain",0) or r.get("price_change_pct",0) or 0
            vr    = r.get("volume_ratio",0)
            ps    = r.get("pattern_score",0)
            score = 0.0

            # Pre-market / change intraday: max 40pt
            if pg>=50: score+=40
            elif pg>=30: score+=30
            elif pg>=20: score+=20
            elif pg>=10: score+=10
            elif pg>=5:  score+=5

            # Volume ratio: max 25pt
            if vr>=10: score+=25
            elif vr>=5: score+=18
            elif vr>=3: score+=12
            elif vr>=1.5: score+=5

            # Pattern score: max 35pt
            score += min(ps, 35)

            r["ai_score"] = round(score, 1)
            return r if r["ai_score"] >= 5 else None

        except Exception as e:
            logger.debug(f"[Screener] process {tk}: {e}"); return None
    with ThreadPoolExecutor(max_workers=10) as ex:
        futs = {ex.submit(_process, r): r for r in candidates}
        for fut in as_completed(futs, timeout=120):
            result = fut.result()
            if result:
                final.append(result); _save_result(result)
                if on_result:
                    try: on_result(result)
                    except: pass
    final.sort(key=lambda x: x.get("ai_score",0), reverse=True)
    final = final[:crit["max_results"]]
    logger.info(f"[Screener] {len(final)} rezultate in {time.time()-t0:.1f}s")
    _diag_set({
        "stage":        "run_full_scan",
        "ok":           True,
        "source_stats": source_stats,
        "criteria":     eff,
        "candidates":   len(candidates),
        "final":        len(final),
        "elapsed_sec":  round(time.time() - t0, 2),
    })
    return final

class AutoScanner:
    def __init__(self, criteria=None, on_found=None):
        self.criteria={**DEFAULT_CRITERIA,**(criteria or {})}; self.on_found=on_found
        self._thread=None; self._running=False; self._last_run=0.0
        self._results=[]; self._lock=threading.Lock()
    def start(self):
        if self._running: return
        self._running=True
        self._thread=threading.Thread(target=self._loop,daemon=True,name="AutoScanner")
        self._thread.start(); logger.info("[AutoScanner] Pornit ✅")
    def stop(self): self._running=False
    def trigger_now(self):
        results=run_full_scan(self.criteria)
        with self._lock: self._results=results; self._last_run=time.time()
        if results and self.on_found:
            try: self.on_found(results)
            except Exception as e: logger.error(f"[AutoScanner] on_found: {e}")
        return results
    def get_results(self):
        with self._lock: return list(self._results)
    def get_status(self):
        active_sources = [n for n, s in SCAN_SOURCES.items() if s["enabled"]]
        return {"running":self._running,
                "last_run":datetime.fromtimestamp(self._last_run).isoformat() if self._last_run else None,
                "results_count":len(self._results),
                "tv_available":  _TV_OK,
                "tv_http":       _REQ_OK,
                "yf_available":  _YF_OK,
                "http_available":_REQ_OK,
                "databento":     _DB_OK,
                "alpaca":        _ALPACA_OK,
                "active_sources":active_sources,
                "sources_status":get_scan_sources_status(),
                "scan_source":   "tv_lib" if _TV_OK else ("tv_http" if _REQ_OK else "universe"),
                "next_run_min":round(max(0,self.criteria["scan_interval_min"]-(time.time()-self._last_run)/60),1) if self._last_run else 0,
                "criteria":self.criteria,"in_premarket":_is_premarket_hours()}
    def update_criteria(self, c: dict):
        with self._lock: self.criteria.update(c)
        try: save_criteria_to_disk(self.criteria)
        except Exception: pass
    def _loop(self):
        interval=self.criteria["scan_interval_min"]*60
        while self._running:
            if time.time()-self._last_run>=interval:
                try:
                    results=run_full_scan(self.criteria)
                    with self._lock: self._results=results; self._last_run=time.time()
                    if results and self.on_found: self.on_found(results)
                except Exception as e: logger.error(f"[AutoScanner] loop: {e}")
            time.sleep(30)

_auto_scanner: Optional[AutoScanner] = None
_scanner_lock = threading.Lock()
def get_auto_scanner(criteria=None, on_found=None) -> AutoScanner:
    global _auto_scanner
    if _auto_scanner is None:
        with _scanner_lock:
            if _auto_scanner is None:
                _auto_scanner = AutoScanner(criteria=criteria, on_found=on_found)
    return _auto_scanner

def format_scan_result_tg(r: dict) -> str:
    t=r.get("ticker","?"); price=r.get("price",0); pg=r.get("premarket_gain",0)
    vr=r.get("volume_ratio",0); mc=(r.get("market_cap",0) or 0)/1e6
    fl=(r.get("float_shares",0) or 0)/1e6; rsi=r.get("rsi_14")
    score=r.get("ai_score",0); pat=r.get("pattern_name","N/A"); mods=r.get("dt_modules",[])
    icon="🔥" if score>=70 else "✅" if score>=50 else "⚪"
    pg_ic="🚀" if pg>=30 else "📈"
    lines=[f"{'━'*30}",f"{icon} <b>{t}</b>   Score: <b>{score:.0f}/100</b>",
           f"💲 ${price:.2f}   {pg_ic} +{pg:.1f}%",
           f"📦 Vol: <b>{vr:.1f}x</b>  |  RSI: {rsi or 'N/A'}",
           f"🏦 MCap ${mc:.0f}M  |  Float {fl:.1f}M",
           f"📊 Pattern: <b>{pat}</b>"]
    if mods: lines.append("🎯 "+" | ".join(m["module"] for m in mods[:3]))
    return "\n".join(lines)

def format_scan_summary_tg(results: list) -> str:
    if not results: return "🔍 <b>Auto-Scanner:</b> Niciun ticker găsit."
    lines=[f"🔍 <b>AUTO-SCANNER — {len(results)} tickere</b>",
           f"⏰ {datetime.now().strftime('%H:%M %d/%m/%Y')}",
           f"{'📈 Pre-market' if _is_premarket_hours() else '📊 Intraday'} scan\n"]
    for r in results[:5]:
        pg=r.get("premarket_gain",0); pat=r.get("pattern_name","?"); score=r.get("ai_score",0)
        icon="🔥" if score>=70 else "✅"
        lines.append(f"{icon} <b>{r['ticker']}</b>  +{pg:.1f}%  {pat}  [{score:.0f}pt]")
    if len(results)>5: lines.append(f"\n... și alți {len(results)-5}. /scanlist")
    return "\n".join(lines)



# ─────────────────────────────────────────────────────────────────────────────
#  ENRICH EXTERNAL TICKERS
#  Trece tickere din TV / Finviz prin pipeline-ul complet:
#    criterii utilizator → _fetch_ticker → _rsi_http → _patterns (DanToma) → scoring
# ─────────────────────────────────────────────────────────────────────────────

def enrich_external_tickers(
    tickers:    list[str | dict],
    criteria:   dict | None = None,
    source_tag: str  = "external",
    skip_criteria_filter: bool = False,
    on_result   = None,
) -> list[dict]:
    """
    Primeste o lista de tickere (string sau dict cu date partiale) din TV/Finviz
    si le trece prin acelasi pipeline ca run_full_scan:
      1. Filtrare dupa criteriile utilizatorului (price, volume, mktcap)
      2. _fetch_ticker → date complete (price, volume, mktcap, float)
      3. _rsi_http     → RSI 14
      4. _patterns     → module DanToma (M1..M11, H&S, Double Top etc.)
      5. TV score      → module suplimentare din datele externe (RSI, MACD, BB)
      6. Scoring compozit → ai_score 0-100

    Returneaza lista sortata dupa ai_score, salvata in DB screener.

    tickers: poate fi:
      - ["AAPL", "TSLA"] — doar simboluri
      - [{"ticker":"AAPL","price":150,"change_pct":5.2,...}] — deja cu date partiale din TV/Finviz
    skip_criteria_filter: daca True, trece toti tickerii indiferent de price/volume
    """
    from concurrent.futures import ThreadPoolExecutor, as_completed

    crit = {**_CRITERIA_DEFAULT, **(criteria or DEFAULT_CRITERIA)}
    eff  = _effective_criteria(crit)

    # Normalizeaza input la lista de dicts
    raw: list[dict] = []
    for t in tickers:
        if isinstance(t, str):
            raw.append({"ticker": t.upper().strip(), "source": source_tag})
        elif isinstance(t, dict) and t.get("ticker"):
            r = dict(t)
            r["ticker"] = str(r["ticker"]).upper().strip()
            r.setdefault("source", source_tag)
            raw.append(r)

    if not raw:
        return []

    logger.info(f"[Screener] enrich_external: {len(raw)} tickere din {source_tag}")

    def _process_external(r: dict):
        tk = r.get("ticker", "")
        if not tk:
            return None
        try:
            # ── 1. Completeaza date lipsa din YF ─────────────────────────────
            # Daca nu avem pret sau volum, facem fetch complet
            if not r.get("price") or not r.get("volume"):
                fetched = _fetch_ticker(tk)
                if fetched:
                    # Merge: datele externe au prioritate daca exista
                    for k, v in fetched.items():
                        if k not in r or not r[k]:
                            r[k] = v

            price  = float(r.get("price") or 0)
            volume = int(r.get("volume") or 0)

            if price <= 0:
                logger.debug(f"[Enrich] {tk}: pret 0 — skip")
                return None

            # ── 2. Filtru criterii (optional) ────────────────────────────────
            if not skip_criteria_filter:
                if not (eff["price_min"] <= price <= eff["price_max"]):
                    logger.debug(f"[Enrich] {tk}: pret {price} out of range [{eff['price_min']},{eff['price_max']}]")
                    return None
                if volume > 0 and volume < eff.get("volume_min", 0) * 0.3:
                    # Relaxat: 30% din minimul normal pt externe
                    logger.debug(f"[Enrich] {tk}: volum {volume} prea mic")
                    return None

            # ── 3. RSI ───────────────────────────────────────────────────────
            if not r.get("rsi_14"):
                r["rsi_14"] = _rsi_http(tk)

            # ── 4. Patterns DanToma (OHLCV complet) ─────────────────────────
            pat = _patterns(tk)

            # ── 5. Module suplimentare din datele externe ────────────────────
            tv_modules = []
            tv_score   = 0.0

            rsi_v    = float(r.get("rsi_14") or r.get("rsi") or 50)
            macd     = float(r.get("macd") or r.get("macd_macd") or 0)
            macd_sig = float(r.get("macd_signal") or 0)
            stoch_k  = float(r.get("stoch_k") or r.get("k") or 50)
            gap      = float(r.get("gap_pct") or r.get("premarket_gain") or r.get("change_pct") or 0)
            high52w  = float(r.get("high_52w") or r.get("week52_high") or r.get("High.All") or 0)
            low52w   = float(r.get("low_52w") or r.get("week52_low") or r.get("Low.All") or 0)
            sma20    = float(r.get("sma20") or r.get("SMA20") or 0)
            sma50    = float(r.get("sma50") or r.get("SMA50") or 0)
            bb_upper = float(r.get("bb_upper") or r.get("BB.upper") or 0)
            rec      = float(r.get("recommend") or r.get("Recommend.All") or 0)  # TV AI rating
            rel_vol  = float(r.get("rel_volume") or r.get("relative_volume_10d_calc") or r.get("volume_ratio") or 1)
            perf1m   = float(r.get("perf_month") or r.get("perf_1m") or 0)
            short_f  = float(r.get("short_float") or 0)

            # RSI oversold (long bias) sau overbought (short bias)
            if rsi_v >= 75:
                tv_modules.append({"module": "RSI Overbought Extrem", "score": 20,
                    "details": f"RSI={rsi_v:.1f} ≥ 75"})
                tv_score += 20
            elif rsi_v >= 70:
                tv_modules.append({"module": "RSI Overbought", "score": 12,
                    "details": f"RSI={rsi_v:.1f} ≥ 70"})
                tv_score += 12
            elif rsi_v <= 25:
                tv_modules.append({"module": "RSI Oversold Extrem", "score": 18,
                    "details": f"RSI={rsi_v:.1f} ≤ 25"})
                tv_score += 18
            elif rsi_v <= 30:
                tv_modules.append({"module": "RSI Oversold", "score": 10,
                    "details": f"RSI={rsi_v:.1f} ≤ 30"})
                tv_score += 10

            # MACD bearish crossover
            if macd < macd_sig and macd < 0:
                tv_modules.append({"module": "MACD Bearish Cross", "score": 10,
                    "details": f"MACD={macd:.3f} < Signal={macd_sig:.3f}"})
                tv_score += 10

            # MACD bullish crossover
            elif macd > macd_sig and macd > 0:
                tv_modules.append({"module": "MACD Bullish Cross", "score": 8,
                    "details": f"MACD={macd:.3f} > Signal={macd_sig:.3f}"})
                tv_score += 8

            # Stochastic
            if stoch_k >= 80:
                tv_modules.append({"module": "Stoch Overbought", "score": 8,
                    "details": f"Stoch K={stoch_k:.1f} ≥ 80"})
                tv_score += 8
            elif stoch_k <= 20:
                tv_modules.append({"module": "Stoch Oversold", "score": 8,
                    "details": f"Stoch K={stoch_k:.1f} ≤ 20"})
                tv_score += 8

            # Gap / miscare mare
            if gap >= 50:
                tv_modules.append({"module": "M5 Gap & Go (extern)", "score": 30,
                    "details": f"Gap +{gap:.1f}%"})
                tv_score += 30
            elif gap >= 20:
                tv_modules.append({"module": "Gap Semnificativ", "score": 15,
                    "details": f"+{gap:.1f}%"})
                tv_score += 15
            elif gap >= 10:
                tv_modules.append({"module": "Gap Moderat", "score": 8,
                    "details": f"+{gap:.1f}%"})
                tv_score += 8

            # Near 52w High
            if high52w and price:
                dist = (high52w - price) / high52w * 100
                if dist <= 2:
                    tv_modules.append({"module": "Near 52w High", "score": 15,
                        "details": f"La {dist:.1f}% de max ${high52w:.2f}"})
                    tv_score += 15
                elif dist <= 5:
                    tv_modules.append({"module": "Aproape 52w High", "score": 8,
                        "details": f"La {dist:.1f}% de max ${high52w:.2f}"})
                    tv_score += 8

            # Supraextins vs SMA20
            if sma20 and price > sma20 * 1.30:
                tv_modules.append({"module": "Supraextins SMA20", "score": 10,
                    "details": f"{((price/sma20)-1)*100:.0f}% peste SMA20"})
                tv_score += 10

            # Bollinger Band upper touch
            if bb_upper and price >= bb_upper * 0.98:
                tv_modules.append({"module": "BB Upper Touch", "score": 8,
                    "details": f"${price:.2f} ≈ BB Upper ${bb_upper:.2f}"})
                tv_score += 8

            # TV AI recommendation (Strong Buy / Strong Sell)
            if rec >= 0.5:
                tv_modules.append({"module": "TV Strong Buy", "score": 12,
                    "details": f"Recomandare AI: {rec:.2f}"})
                tv_score += 12
            elif rec <= -0.5:
                tv_modules.append({"module": "TV Strong Sell", "score": 12,
                    "details": f"Recomandare AI: {rec:.2f}"})
                tv_score += 12

            # Relative volume ridicat
            if rel_vol >= 5:
                tv_modules.append({"module": "Volum Relativ Extrem", "score": 20,
                    "details": f"{rel_vol:.1f}x avg"})
                tv_score += 20
            elif rel_vol >= 3:
                tv_modules.append({"module": "Volum Relativ Mare", "score": 12,
                    "details": f"{rel_vol:.1f}x avg"})
                tv_score += 12
            elif rel_vol >= 2:
                tv_modules.append({"module": "Volum Relativ", "score": 6,
                    "details": f"{rel_vol:.1f}x avg"})
                tv_score += 6

            # Short float ridicat → squeeze potential
            if short_f >= 30:
                tv_modules.append({"module": "Short Squeeze High", "score": 15,
                    "details": f"Short float {short_f:.1f}%"})
                tv_score += 15
            elif short_f >= 20:
                tv_modules.append({"module": "Short Squeeze Med", "score": 8,
                    "details": f"Short float {short_f:.1f}%"})
                tv_score += 8

            # Performanta 1 luna parabolica
            if perf1m >= 200:
                tv_modules.append({"module": "M6 Parabolic 1M", "score": 25,
                    "details": f"+{perf1m:.0f}% in 1 luna"})
                tv_score += 25
            elif perf1m >= 100:
                tv_modules.append({"module": "Crestere 1M", "score": 12,
                    "details": f"+{perf1m:.0f}% in 1 luna"})
                tv_score += 12

            # ── 6. Combina module OHLCV (DanToma) + module externe ───────────
            all_modules = (pat.get("dt_modules") or []) + tv_modules
            combined_score = (pat.get("pattern_score") or 0) + tv_score

            if all_modules:
                best = max(all_modules, key=lambda x: x["score"])
                r["pattern_name"]  = best["module"]
                r["pattern_score"] = round(combined_score, 1)
                r["dt_modules"]    = all_modules
            else:
                r.update(pat)

            # ── 7. Scoring compozit final ─────────────────────────────────────
            pg    = gap  # change% din sursa externa
            vr    = rel_vol
            ps    = r.get("pattern_score", 0)
            score = 0.0

            # Change / gap: max 40pt
            if   pg >= 50: score += 40
            elif pg >= 30: score += 30
            elif pg >= 20: score += 20
            elif pg >= 10: score += 10
            elif pg >= 5:  score += 5

            # Volume ratio: max 25pt
            if   vr >= 10: score += 25
            elif vr >= 5:  score += 18
            elif vr >= 3:  score += 12
            elif vr >= 1.5:score += 5

            # Pattern score: max 35pt
            score += min(ps, 35)

            r["ai_score"]       = round(score, 1)
            r["source"]         = source_tag
            r["enrich_ts"]      = int(time.time())

            # Salveaza in DB screener (aceleasi tabele ca run_full_scan)
            _save_result(r)

            if on_result:
                try:
                    on_result(r)
                except Exception:
                    pass

            return r

        except Exception as e:
            logger.debug(f"[Enrich] {tk}: {e}")
            return None

    # Procesare paralela
    results = []
    with ThreadPoolExecutor(max_workers=8, thread_name_prefix="enrich") as ex:
        futs = [ex.submit(_process_external, r) for r in raw]
        for fut in as_completed(futs, timeout=120):
            res = fut.result()
            if res and res.get("ai_score", 0) >= 0:
                results.append(res)

    results.sort(key=lambda x: x.get("ai_score", 0), reverse=True)
    logger.info(f"[Screener] enrich_external: {len(results)}/{len(raw)} au trecut pipeline-ul")
    return results

if __name__=="__main__":
    print("="*60); print("  AUTO-SCANNER v3 — Multi-Source"); print("="*60)
    print(f"  TV Screener:   {'✅ librarie' if _TV_OK else '❌ fallback HTTP'}")
    print(f"  yfinance:      {'✅' if _YF_OK else '❌ fallback HTTP'}")
    print(f"  requests:      {'✅' if _REQ_OK else '❌ CRITIC — pip install requests'}")
    print(f"  Databento:     {'✅ activ' if _DB_OK else '❌ pip install databento + DATABENTO_KEY'}")
    print(f"  Alpaca:        {'✅ activ' if _ALPACA_OK else '❌ pip install alpaca-py + credentiale'}")
    print("─"*60)
    print("  SURSE ACTIVE:")
    for name, src in SCAN_SOURCES.items():
        icon = "✅" if src["enabled"] else "⬜"
        print(f"  {icon} [{src['prio']}] {src['name']:30s} ({name})")
    print("─"*60)
    fv=_get_finviz_tickers()
    print(f"  Finviz tickers: {len(fv)} | Universe: {len(fv)+len(_UNIVERSE)}")
    print(f"  Pre-market: {'✅' if _is_premarket_hours() else '❌ (criterii relaxate)'}")
    print("="*60)
    results = run_full_scan(on_result=lambda r: print(f"  → {r['ticker']} ${r['price']:.2f} {r.get('ai_score',0):.0f}pt [{r.get('source','')}]"))
    print(f"\nTotal: {len(results)} tickere")
    for r in results: print(format_scan_result_tg(r)); print()
