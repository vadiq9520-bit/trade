#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
FINVIZ.PY — Integrare Finviz v1
================================
Functionalitati:
  1. Screener public   — filtre avansate fara cont (HTML parser)
  2. Elite session     — login cu email/parola, date real-time, CSV export
  3. Ticker detail     — date complete pentru un simbol (fundamentale + tehnic)
  4. Alerte Finviz     — alerte setate in cont Elite
  5. Portfolio         — pozitii din portofoliu Elite
  6. Flask routes      — /api/fv/scan, /api/fv/ticker, /api/fv/account etc.

Finviz screener URL format:
  https://finviz.com/screener.ashx?v=111&f=FILTERS&o=SORT&r=ROW_START
  Filtre: cap_smallover, rsi_os30, ta_change_u5, sh_avgvol_o200, geo_usa ...
"""

import re
import time
import json
import logging
import sqlite3
import threading
import requests
from datetime import datetime, timedelta
from typing import Optional

logger = logging.getLogger("finviz")

# ─── Cache ────────────────────────────────────────────────────────────────────
_cache: dict = {}
_cache_lock  = threading.Lock()
_CACHE_TTL   = 180  # 3 minute

def _cache_get(k):
    with _cache_lock:
        e = _cache.get(k)
        if e and time.time() - e[0] < _CACHE_TTL:
            return e[1]
    return None

def _cache_set(k, v, ttl: int = None):
    with _cache_lock:
        _cache[k] = (time.time(), v, ttl or _CACHE_TTL)

# ─── HTTP helper ──────────────────────────────────────────────────────────────
_BASE_HEADERS = {
    "User-Agent": ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                   "AppleWebKit/537.36 (KHTML, like Gecko) "
                   "Chrome/124.0.0.0 Safari/537.36"),
    "Accept":          "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
    "Accept-Encoding": "gzip, deflate, br",
    "Referer":         "https://finviz.com/",
}

def _http_get(url: str, params: dict = None, headers: dict = None,
              cookies: dict = None, timeout: int = 15) -> Optional[requests.Response]:
    hdrs = {**_BASE_HEADERS, **(headers or {})}
    try:
        r = requests.get(url, params=params, headers=hdrs,
                         cookies=cookies, timeout=timeout, allow_redirects=True)
        if r.status_code == 200:
            return r
        logger.debug(f"[Finviz] GET {url} → HTTP {r.status_code}")
        return None
    except Exception as e:
        logger.debug(f"[Finviz] GET {url}: {e}")
        return None

# ─────────────────────────────────────────────────────────────────────────────
#  1. SCREENER PUBLIC (fara cont)
# ─────────────────────────────────────────────────────────────────────────────

# Mapare filtre Finviz → valori URL
FILTER_PRESETS = {
    # Capitalizare
    "cap_nano":        "cap_nano",        # <$50M
    "cap_micro":       "cap_micro",       # $50M-$300M
    "cap_small":       "cap_small",       # $300M-$2B
    "cap_mid":         "cap_mid",         # $2B-$10B
    "cap_large":       "cap_large",       # >$10B
    "cap_smallover":   "cap_smallover",   # >$300M

    # RSI
    "rsi_os30":        "ta_rsi_os30",    # RSI < 30 (oversold)
    "rsi_ob70":        "ta_rsi_ob70",    # RSI > 70 (overbought)
    "rsi_os40":        "ta_rsi_os40",    # RSI < 40
    "rsi_ob60":        "ta_rsi_ob60",    # RSI > 60

    # Change
    "change_u5":       "ta_change_u5",   # Change > 5%
    "change_u10":      "ta_change_u10",  # Change > 10%
    "change_u20":      "ta_change_u20",  # Change > 20%
    "change_d5":       "ta_change_d5",   # Change < -5%
    "change_d10":      "ta_change_d10",  # Change < -10%

    # Volum
    "vol_o50":         "sh_avgvol_o50",  # Avg vol > 50K
    "vol_o100":        "sh_avgvol_o100", # Avg vol > 100K
    "vol_o200":        "sh_avgvol_o200", # Avg vol > 200K
    "vol_o500":        "sh_avgvol_o500", # Avg vol > 500K

    # Pret
    "price_u5":        "sh_price_u5",    # Pret < $5
    "price_u10":       "sh_price_u10",   # Pret < $10
    "price_o1":        "sh_price_o1",    # Pret > $1
    "price_o5":        "sh_price_o5",    # Pret > $5
    "price_o10":       "sh_price_o10",   # Pret > $10

    # Float
    "float_u5":        "sh_float_u5",    # Float < 5M
    "float_u10":       "sh_float_u10",   # Float < 10M
    "float_u50":       "sh_float_u50",   # Float < 50M

    # Geo
    "geo_usa":         "geo_usa",        # Doar SUA

    # Pattern
    "pat_doji":        "ta_candlestick_doji",
    "pat_hammer":      "ta_candlestick_hammer",

    # SMA
    "above_sma20":     "ta_sma20_pc",    # Pret > SMA20
    "below_sma20":     "ta_sma20_pb",    # Pret < SMA20
    "above_sma50":     "ta_sma50_pc",    # Pret > SMA50
    "below_sma200":    "ta_sma200_pb",   # Pret < SMA200

    # Earnings
    "earnings_today":  "earningsdate_today",
    "earnings_week":   "earningsdate_thisweek",
}

SORT_OPTIONS = {
    "change_desc":   "-change",
    "change_asc":    "change",
    "volume_desc":   "-volume",
    "volume_asc":    "volume",
    "rsi_desc":      "-rsi",
    "rsi_asc":       "rsi",
    "price_desc":    "-price",
    "price_asc":     "price",
    "market_cap":    "-marketcap",
    "rel_volume":    "-relativevolume",
}

def _parse_screener_html(html: str) -> list[dict]:
    """
    Parseaza HTML-ul screener-ului Finviz v=111 (Overview).
    Extrage: ticker, company, sector, industry, country, market_cap,
             pe, price, change, volume.
    """
    results = []

    # Extrage randul de date din tabelul screener
    # Pattern pentru randul complet cu toate coloanele
    row_pattern = re.compile(
        r'quote\.ashx\?t=([A-Z]{1,6})["\s][^>]*>([^<]*)</a>'  # ticker, nu mai este company
        r'.*?</tr>',
        re.DOTALL
    )

    # Alternativa mai robusta: extrage ticker + date separate
    # Tickers
    tickers = list(dict.fromkeys(re.findall(r'quote\.ashx\?t=([A-Z]{1,6})["\s]', html)))

    # Date din tabelul structurat (v=111 columns: 0=No, 1=Ticker, 2=Company, 3=Sector,
    # 4=Industry, 5=Country, 6=Mkt Cap, 7=P/E, 8=Price, 9=Change, 10=Volume)
    table_match = re.search(
        r'<table[^>]*class="[^"]*screener-table[^"]*"[^>]*>(.*?)</table>',
        html, re.DOTALL
    )

    # Parse rows cu regex pe celule TD
    cell_data: dict[str, dict] = {}
    # Fiecare rand de date incepe cu un nr ordinal si un link quote.ashx
    row_re = re.compile(
        r'>\s*\d+\s*</td>\s*'                              # nr ordinal
        r'<td[^>]*><a[^>]*t=([A-Z]{1,6})[^>]*>.*?</a></td>'  # ticker
        r'<td[^>]*><a[^>]*>([^<]*)</a></td>'              # company
        r'<td[^>]*>([^<]*)</td>'                           # sector
        r'<td[^>]*>([^<]*)</td>'                           # industry
        r'<td[^>]*>([^<]*)</td>'                           # country
        r'<td[^>]*>([^<]*)</td>'                           # market cap
        r'<td[^>]*>([^<]*)</td>'                           # P/E
        r'<td[^>]*>([^<]*)</td>'                           # price
        r'<td[^>]*>([^<-]*[-+]?[^<]*)</td>'               # change
        r'<td[^>]*>([^<]*)</td>',                          # volume
        re.DOTALL
    )

    for m in row_re.finditer(html):
        try:
            tk      = m.group(1).strip()
            company = m.group(2).strip()
            sector  = m.group(3).strip()
            industry= m.group(4).strip()
            country = m.group(5).strip()
            mcap_s  = m.group(6).strip()
            pe_s    = m.group(7).strip()
            price_s = m.group(8).strip()
            chg_s   = m.group(9).strip().replace("%", "")
            vol_s   = m.group(10).strip()

            price = _parse_num(price_s)
            chg   = _parse_num(chg_s)
            vol   = _parse_vol(vol_s)
            mcap  = _parse_mcap(mcap_s)
            pe    = _parse_num(pe_s)

            cell_data[tk] = {
                "ticker":      tk,
                "company":     company,
                "sector":      sector,
                "industry":    industry,
                "country":     country,
                "market_cap":  mcap,
                "pe":          pe,
                "price":       price,
                "change_pct":  chg,
                "volume":      vol,
                "source":      "finviz",
            }
        except Exception:
            pass

    # Fallback: extrage ticker + price + change din HTML simplu
    if not cell_data:
        simple = re.findall(
            r'quote\.ashx\?t=([A-Z]{1,6})[^>]*>[^<]*</a>'
            r'.*?\$\s*([\d.]+).*?([+-][\d.]+)%',
            html, re.DOTALL
        )
        for (tk, pr, chg) in simple[:50]:
            if tk not in cell_data:
                cell_data[tk] = {
                    "ticker":     tk,
                    "price":      _parse_num(pr),
                    "change_pct": _parse_num(chg),
                    "source":     "finviz",
                }

    # Pastreaza ordinea din lista tickers
    for tk in tickers:
        if tk in cell_data:
            results.append(cell_data[tk])
        elif tk:
            results.append({"ticker": tk, "source": "finviz"})

    return results


def _parse_num(s: str) -> Optional[float]:
    try:
        return float(str(s).replace(",", "").replace("%", "").strip())
    except Exception:
        return None

def _parse_vol(s: str) -> int:
    """Parseaza volum: '1.23M' → 1230000, '500K' → 500000"""
    s = str(s).strip().upper().replace(",", "")
    try:
        if s.endswith("M"):
            return int(float(s[:-1]) * 1_000_000)
        if s.endswith("K"):
            return int(float(s[:-1]) * 1_000)
        if s.endswith("B"):
            return int(float(s[:-1]) * 1_000_000_000)
        return int(float(s))
    except Exception:
        return 0

def _parse_mcap(s: str) -> Optional[float]:
    """'1.23B' → 1.23e9, '500M' → 5e8"""
    s = str(s).strip().upper()
    try:
        if s.endswith("B"):
            return float(s[:-1]) * 1e9
        if s.endswith("M"):
            return float(s[:-1]) * 1e6
        if s.endswith("K"):
            return float(s[:-1]) * 1e3
        return float(s.replace(",", "")) if s else None
    except Exception:
        return None


def fv_scan(
    filters: list[str] | None = None,
    sort:    str = "change_desc",
    limit:   int = 50,
    page:    int = 1,
) -> list[dict]:
    """
    Screener Finviz public (fara cont necesar).
    filters: lista de chei din FILTER_PRESETS sau filtre Finviz directe
             ex: ["rsi_os30", "cap_smallover", "geo_usa"]
    sort:    cheie din SORT_OPTIONS sau sort Finviz direct (ex: "-change")
    limit:   max rezultate returnate
    page:    pagina (1-based, 20 rezultate/pagina)
    """
    cache_key = f"fv_scan_{','.join(sorted(filters or []))}_{sort}_{page}"
    cached = _cache_get(cache_key)
    if cached is not None:
        return cached[:limit]

    # Construieste lista de filtre URL
    url_filters = []
    for f in (filters or []):
        url_filters.append(FILTER_PRESETS.get(f, f))
    filter_str = ",".join(url_filters)

    sort_val = SORT_OPTIONS.get(sort, sort)
    row_start = (page - 1) * 20 + 1

    url = (
        "https://finviz.com/screener.ashx"
        f"?v=111"
        f"{'&f=' + filter_str if filter_str else ''}"
        f"&o={sort_val}"
        f"&r={row_start}"
    )

    logger.debug(f"[Finviz] Scan URL: {url}")
    r = _http_get(url)
    if not r:
        return []

    results = _parse_screener_html(r.text)

    # Extrage si total count din HTML
    total_match = re.search(r'Total:\s*<[^>]*>(\d+)', r.text)
    total = int(total_match.group(1)) if total_match else len(results)
    logger.info(f"[Finviz] Scan: {len(results)} rezultate (total: {total})")

    _cache_set(cache_key, results)
    return results[:limit]


# ── Filtre Finviz din criteriile utilizatorului ──────────────────────────────

def _criteria_to_fv_filters(criteria: dict | None = None) -> list[str]:
    """
    Traduce criteriile scannerului (scanner_criteria.json) în filtre Finviz URL.
    Acestea sunt criteriile REALE ale utilizatorului, nu hardcoded.

    Criterii curente:
      price_min=2, price_max=15
      mktcap_min=300M, mktcap_max=500M
      float_min=1M, float_max=50M
      volume_min=1_000_000
      volume_ratio_min=2.5
      premarket_gain_min=15%
      exchanges: NASDAQ, NYSE, AMEX
    """
    if criteria is None:
        try:
            import json, os
            crit_path = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                                     "data", "scanner_criteria.json")
            with open(crit_path) as f:
                criteria = json.load(f)
        except Exception:
            criteria = {}

    filters = ["geo_usa"]  # intotdeauna SUA

    # ── Pret ────────────────────────────────────────────────────────────────
    p_min = int(criteria.get("price_min", 2))
    p_max = int(criteria.get("price_max", 15))
    filters.append(f"sh_price_o{p_min}")
    filters.append(f"sh_price_u{p_max}")

    # ── Market Cap ───────────────────────────────────────────────────────────
    # Finviz market cap filters: cap_nano(<50M), cap_micro(50-300M),
    # cap_small(300M-2B), cap_mid(2B-10B), cap_large(>10B)
    mktcap_min = criteria.get("mktcap_min", 300_000_000)
    mktcap_max = criteria.get("mktcap_max", 500_000_000)
    # Criterii: 300M-500M = small cap
    if mktcap_min >= 300_000_000 and mktcap_max <= 2_000_000_000:
        filters.append("cap_small")
    elif mktcap_min >= 50_000_000 and mktcap_max <= 300_000_000:
        filters.append("cap_micro")
    elif mktcap_min >= 300_000_000:
        filters.append("cap_smallover")   # > $300M

    # ── Float ────────────────────────────────────────────────────────────────
    # Finviz float filters: sh_float_u5, u10, u20, u50, u100, u500, o500
    float_max = criteria.get("float_max", 50_000_000)
    if float_max <= 5_000_000:
        filters.append("sh_float_u5")
    elif float_max <= 10_000_000:
        filters.append("sh_float_u10")
    elif float_max <= 20_000_000:
        filters.append("sh_float_u20")
    elif float_max <= 50_000_000:
        filters.append("sh_float_u50")
    elif float_max <= 100_000_000:
        filters.append("sh_float_u100")

    # ── Volum ────────────────────────────────────────────────────────────────
    # Finviz: sh_avgvol_o50, o100, o200, o500, o750, o1000, o2000
    vol_min = criteria.get("volume_min", 1_000_000)
    vol_k   = vol_min // 1000  # in mii
    # Cel mai apropiat threshold disponibil
    vol_thresholds = [50, 100, 200, 500, 750, 1000, 2000]
    vol_thresh = max((t for t in vol_thresholds if t <= vol_k), default=50)
    filters.append(f"sh_avgvol_o{vol_thresh}")

    return filters


def _criteria_filters_with_change(criteria: dict | None = None,
                                   change_min_pct: float = 15.0) -> list[str]:
    """Filtrele de baza + filtru de change% pentru pre-market/intraday."""
    base = _criteria_to_fv_filters(criteria)
    # Finviz change filters: ta_change_u5, u10, u15, u20, u30, u50
    if change_min_pct >= 50:
        base.append("ta_change_u50")
    elif change_min_pct >= 30:
        base.append("ta_change_u30")
    elif change_min_pct >= 20:
        base.append("ta_change_u20")
    elif change_min_pct >= 15:
        base.append("ta_change_u15")
    elif change_min_pct >= 10:
        base.append("ta_change_u10")
    elif change_min_pct >= 5:
        base.append("ta_change_u5")
    return base


# ── Scan-uri predefinite (folosesc criteriile utilizatorului) ─────────────────

def fv_scan_oversold(limit: int = 30, criteria: dict = None) -> list[dict]:
    """RSI < 30 + criteriile utilizatorului ($2-15, float<50M, vol>1M)."""
    filters = _criteria_to_fv_filters(criteria) + ["ta_rsi_os30"]
    return fv_scan(filters=filters, sort="rsi_asc", limit=limit)

def fv_scan_momentum(limit: int = 30, criteria: dict = None) -> list[dict]:
    """Momentum: change >= 15% + criteriile utilizatorului."""
    crit = criteria or {}
    pg   = crit.get("premarket_gain_min", 15.0)
    filters = _criteria_filters_with_change(crit, change_min_pct=pg)
    return fv_scan(filters=filters, sort="change_desc", limit=limit)

def fv_scan_short_squeeze(limit: int = 30, criteria: dict = None) -> list[dict]:
    """Short squeeze: float mic + volum mare + gain — criteriile utilizatorului."""
    filters = _criteria_filters_with_change(criteria, change_min_pct=5.0)
    return fv_scan(filters=filters, sort="rel_volume", limit=limit)

def fv_scan_earnings(limit: int = 20, criteria: dict = None) -> list[dict]:
    """Earnings azi + criteriile utilizatorului."""
    filters = _criteria_to_fv_filters(criteria) + ["earningsdate_today"]
    return fv_scan(filters=filters, sort="change_desc", limit=limit)

def fv_scan_overbought(limit: int = 30, criteria: dict = None) -> list[dict]:
    """RSI > 70 + criteriile utilizatorului (potential short)."""
    filters = _criteria_to_fv_filters(criteria) + ["ta_rsi_ob70"]
    return fv_scan(filters=filters, sort="rsi_desc", limit=limit)

def fv_scan_small_cap_gainers(limit: int = 30, criteria: dict = None) -> list[dict]:
    """Gainers cu criteriile exacte ale utilizatorului."""
    filters = _criteria_filters_with_change(criteria, change_min_pct=15.0)
    return fv_scan(filters=filters, sort="change_desc", limit=limit)

def fv_scan_custom(price_min=2, price_max=15, vol_min=1_000_000,
                   rsi_max=None, rsi_min=None, float_max=50_000_000,
                   change_min=None, limit=30) -> list[dict]:
    """Scan custom cu parametri specifici — default = criteriile utilizatorului."""
    filters = ["geo_usa"]
    p_lo = max(1, int(price_min))
    p_hi = min(10000, int(price_max))
    filters.append(f"sh_price_o{p_lo}")
    filters.append(f"sh_price_u{p_hi}")

    vol_k = max(50, vol_min // 1000)
    vol_thresholds = [50, 100, 200, 500, 750, 1000, 2000]
    vol_thresh = max((t for t in vol_thresholds if t <= vol_k), default=50)
    filters.append(f"sh_avgvol_o{vol_thresh}")

    if float_max <= 5_000_000:   filters.append("sh_float_u5")
    elif float_max <= 10_000_000: filters.append("sh_float_u10")
    elif float_max <= 20_000_000: filters.append("sh_float_u20")
    elif float_max <= 50_000_000: filters.append("sh_float_u50")

    if rsi_max and rsi_max <= 30:  filters.append("ta_rsi_os30")
    elif rsi_max and rsi_max <= 40: filters.append("ta_rsi_os40")
    if rsi_min and rsi_min >= 70:  filters.append("ta_rsi_ob70")
    elif rsi_min and rsi_min >= 60: filters.append("ta_rsi_ob60")

    if change_min:
        if change_min >= 20:   filters.append("ta_change_u20")
        elif change_min >= 15: filters.append("ta_change_u15")
        elif change_min >= 10: filters.append("ta_change_u10")
        elif change_min >= 5:  filters.append("ta_change_u5")

    return fv_scan(filters=filters, sort="change_desc", limit=limit)


# ─────────────────────────────────────────────────────────────────────────────
#  2. TICKER DETAIL (date complete pentru un simbol)
# ─────────────────────────────────────────────────────────────────────────────

def fv_ticker(symbol: str) -> Optional[dict]:
    """
    Date complete pentru un simbol din pagina quote Finviz.
    Nu necesita cont — date fundamentale + tehnice complete.
    """
    cache_key = f"fv_ticker_{symbol.upper()}"
    cached = _cache_get(cache_key)
    if cached is not None:
        return cached

    url = f"https://finviz.com/quote.ashx?t={symbol.upper()}&ty=c&ta=1&p=d"
    r   = _http_get(url)
    if not r:
        return None

    html = r.text
    data: dict = {"ticker": symbol.upper(), "source": "finviz"}

    # Extrage tabelul de date fundamentale/tehnice (snapshot table)
    # Format: <td class="snapshot-td2-cp">LABEL</td><td class="snapshot-td2">VALUE</td>
    pairs = re.findall(
        r'<td[^>]*class="[^"]*snapshot-td2-cp[^"]*"[^>]*>\s*([^<]+)\s*</td>'
        r'\s*<td[^>]*class="[^"]*snapshot-td2[^"]*"[^>]*>\s*([^<]*(?:<[^>]*>[^<]*</[^>]*>)*[^<]*)\s*</td>',
        html
    )

    # Normalizare etichete → chei Python
    label_map = {
        "Index":          "index",
        "P/E":            "pe",
        "EPS (ttm)":      "eps_ttm",
        "Insider Own":    "insider_own",
        "Shs Outstand":   "shares_outstanding",
        "Perf Week":      "perf_week",
        "Market Cap":     "market_cap_str",
        "Forward P/E":    "forward_pe",
        "EPS next Y":     "eps_next_y",
        "Insider Trans":  "insider_trans",
        "Shs Float":      "float_shares_str",
        "Perf Month":     "perf_month",
        "Income":         "income",
        "PEG":            "peg",
        "EPS next Q":     "eps_next_q",
        "Inst Own":       "inst_own",
        "Short Float":    "short_float",
        "Perf Quarter":   "perf_quarter",
        "Sales":          "sales",
        "P/S":            "ps",
        "EPS this Y":     "eps_this_y",
        "Inst Trans":     "inst_trans",
        "Short Ratio":    "short_ratio",
        "Perf Half Y":    "perf_half_y",
        "Book/sh":        "book_sh",
        "P/B":            "pb",
        "ROA":            "roa",
        "Target Price":   "target_price",
        "Perf Year":      "perf_year",
        "Cash/sh":        "cash_sh",
        "P/C":            "pc",
        "ROE":            "roe",
        "52W Range":      "week52_range",
        "Perf YTD":       "perf_ytd",
        "Dividend":       "dividend",
        "P/FCF":          "pfcf",
        "ROI":            "roi",
        "52W High":       "week52_high",
        "Beta":           "beta",
        "Dividend %":     "dividend_pct",
        "Quick Ratio":    "quick_ratio",
        "Gross Margin":   "gross_margin",
        "52W Low":        "week52_low",
        "ATR (14)":       "atr14",
        "Employees":      "employees",
        "Current Ratio":  "current_ratio",
        "Oper. Margin":   "oper_margin",
        "RSI (14)":       "rsi14",
        "Volatility":     "volatility",
        "Optionable":     "optionable",
        "Debt/Eq":        "debt_eq",
        "Profit Margin":  "profit_margin",
        "Rel Volume":     "rel_volume",
        "Prev Close":     "prev_close",
        "Shortable":      "shortable",
        "LT Debt/Eq":     "lt_debt_eq",
        "Payout":         "payout",
        "Avg Volume":     "avg_volume_str",
        "Price":          "price_str",
        "Recom":          "recom",
        "SMA20":          "sma20_dist",
        "Volume":         "volume_str",
        "Change":         "change_str",
        "SMA50":          "sma50_dist",
        "SMA200":         "sma200_dist",
        "Earnings":       "earnings_date",
        "Company":        "company",
        "Sector":         "sector",
        "Industry":       "industry",
        "Country":        "country",
        "Exchange":       "exchange",
    }

    for label_raw, value_raw in pairs:
        label = label_raw.strip()
        value = re.sub(r'<[^>]+>', '', value_raw).strip()
        key   = label_map.get(label, label.lower().replace(" ", "_").replace("/", "_").replace(".", ""))
        if value and value != "-":
            data[key] = value

    # Parse numerice cheie
    for k in ("rsi14", "atr14", "prev_close", "beta", "rel_volume"):
        if k in data:
            try:
                data[k] = float(str(data[k]).replace("%", "").replace(",", "").strip())
            except Exception:
                pass

    # Parse pret curent
    price_m = re.search(r'class="[^"]*quote-price[^"]*"[^>]*>\s*([\d.]+)', html)
    if price_m:
        data["price"] = float(price_m.group(1))

    # Parse change%
    chg_m = re.search(r'([+-][\d.]+)%\s*</span>', html)
    if chg_m:
        data["change_pct"] = float(chg_m.group(1))

    # Titlu companie
    company_m = re.search(r'<title>([^|<]+)\s*\|', html)
    if company_m and "company" not in data:
        data["company"] = company_m.group(1).strip()

    _cache_set(cache_key, data)
    return data


# ─────────────────────────────────────────────────────────────────────────────
#  3. ELITE SESSION CLIENT
# ─────────────────────────────────────────────────────────────────────────────

# ─────────────────────────────────────────────────────────────────────────────
#  FINVIZ ELITE API CLIENT
#  API key in config: finviz_api_key
#  Base: https://elite.finviz.com/export.ashx
#  v=111  Overview screener  — JSON (Elite)
#  v=152  Full screener CSV  — CSV (Elite)
#  v=161  Quote detail       — JSON (Elite)
# ─────────────────────────────────────────────────────────────────────────────

FV_API_BASE  = "https://elite.finviz.com"
FV_EXPORT    = f"{FV_API_BASE}/export.ashx"   # CSV screener (auth=key)
FV_SCREEN    = f"{FV_API_BASE}/export.ashx"   # alias
FV_QUOTE     = "https://finviz.com/quote.ashx"  # quote page (no Elite needed)

# Coloane returnate de v=111 JSON (in ordine)
_V111_COLS = [
    "no", "ticker", "company", "sector", "industry", "country",
    "market_cap", "pe", "price", "change", "volume",
]

# Coloane complete v=152 CSV
_V152_COLS = [
    "no","ticker","company","sector","industry","country","market_cap",
    "pe","forward_pe","peg","ps","pb","pc","pfcf","dividend","dividend_pct",
    "payout","eps_ttm","eps_this_y","eps_next_y","eps_next_q","eps_next_5y",
    "eps_past_5y","sales_past_5y","eps_yoy_q","sales_yoy_q","shares_outstanding",
    "shares_float","insider_own","insider_trans","inst_own","inst_trans",
    "float_short","short_ratio","roi","roe","roa","debt_eq","lt_debt_eq",
    "gross_margin","oper_margin","profit_margin","payout","quick_ratio",
    "current_ratio","beta","atr14","volatility_week","volatility_month",
    "sma20","sma50","sma200","52w_high","52w_low","rsi14","rel_volume",
    "avg_volume","volume","price","change","recom","target_price",
    "earnings_date","ipo_date","optionable","shortable","index",
]


class FinvizAPIClient:
    """
    Client Finviz Elite API — foloseste cheia API direct.
    Nu necesita login, sesiune sau cookies.
    Rate limit: ~100-200 req/min (Elite).
    """
    _sem = threading.Semaphore(5)  # max 5 cereri simultane

    def __init__(self, api_key: str):
        self.key     = api_key.strip()
        self.session = requests.Session()
        self.session.headers.update(_BASE_HEADERS)

    def _get(self, params: dict, timeout: int = 15) -> Optional[requests.Response]:
        """GET catre Finviz Elite API cu cheia injectata."""
        if not self.key:
            return None
        p = {"auth": self.key, **params}
        with self._sem:
            try:
                r = self.session.get(FV_EXPORT, params=p, timeout=timeout)
                logger.debug(f"[Finviz API] v={params.get('v','?')} → HTTP {r.status_code}")
                if r.status_code == 200:
                    return r
                if r.status_code == 401:
                    logger.error("[Finviz API] 401 — cheia API invalida sau expirata")
                elif r.status_code == 403:
                    logger.error("[Finviz API] 403 — plan insuficient sau IP blocat")
                else:
                    logger.warning(f"[Finviz API] HTTP {r.status_code}: {r.text[:100]}")
                return None
            except Exception as e:
                logger.debug(f"[Finviz API] Eroare: {e}")
                return None

    # ── Screener v=111 JSON (Overview) ───────────────────────────────────────
    def screener(
        self,
        filters: list[str] | None = None,
        sort:    str = "-change",
        limit:   int = 50,
        page:    int = 1,
    ) -> list[dict]:
        """
        Screener JSON — returneaza coloanele de baza (ticker, price, change, volume etc.)
        filters: lista de filtre Finviz ex: ["ta_rsi_os30", "geo_usa", "cap_smallover"]
        """
        cache_key = f"fv_api_{','.join(sorted(filters or []))}_{sort}_{page}"
        cached = _cache_get(cache_key)
        if cached is not None:
            return cached[:limit]

        url_filters = [FILTER_PRESETS.get(f, f) for f in (filters or [])]
        r = self._get({
            "v": "111",
            "f": ",".join(url_filters),
            "o": sort,
            "r": (page - 1) * 20 + 1,
            # export.ashx always returns CSV — no ft param needed
        })
        if not r:
            return []

        # export.ashx returneaza intotdeauna CSV
        results = _parse_export_csv(r.text, limit=limit)

        _cache_set(cache_key, results)
        logger.info(f"[Finviz API] screener: {len(results)} rezultate")
        return results[:limit]

    # ── Screener v=152 CSV (date complete — 65 coloane) ──────────────────────
    def screener_full(
        self,
        filters: list[str] | None = None,
        sort:    str = "-change",
        limit:   int = 50,
    ) -> list[dict]:
        """
        CSV Export complet — 65 coloane (RSI, SMA, BB, short float, target price etc.)
        Cel mai bogat endpoint Finviz Elite.
        """
        cache_key = f"fv_full_{','.join(sorted(filters or []))}_{sort}"
        cached = _cache_get(cache_key)
        if cached is not None:
            return cached[:limit]

        url_filters = [FILTER_PRESETS.get(f, f) for f in (filters or [])]
        r = self._get({
            "v": "152",
            "f": ",".join(url_filters),
            "o": sort,
            "r": 1,
        })
        if not r:
            return []

        # export.ashx returneaza CSV
        results = _parse_export_csv(r.text, limit=limit)

        _cache_set(cache_key, results)
        logger.info(f"[Finviz API] screener_full: {len(results)} rezultate")
        return results

    # ── Quote detail v=161 ────────────────────────────────────────────────────
    def quote(self, symbol: str) -> Optional[dict]:
        """Date complete pentru un singur simbol via API."""
        cache_key = f"fv_api_q_{symbol.upper()}"
        cached = _cache_get(cache_key)
        if cached is not None:
            return cached

        r = self._get({"v": "161", "t": symbol.upper()})
        if not r:
            # Fallback la scraper HTML
            return fv_ticker(symbol)

        try:
            data = r.json()
            row  = data[0] if isinstance(data, list) and data else data
            result = _normalize_full_row(
                row if isinstance(row, dict) else {},
                symbol.upper()
            )
            _cache_set(cache_key, result)
            return result
        except Exception:
            return fv_ticker(symbol)

    def test_key(self) -> dict:
        """Verifica daca cheia e valida facand o cerere simpla."""
        r = self._get({"v": "111", "f": "geo_usa", "o": "-change", "r": 1})
        if r is None:
            return {"ok": False, "msg": "Cheia API invalida sau server inaccesibil"}
        # export.ashx returneaza CSV
        lines = r.text.strip().splitlines()
        count = max(0, len(lines) - 1)  # minus header
        if count >= 0 and len(r.text) > 10:
            return {"ok": True, "msg": f"✅ Finviz API OK — {count} rezultate test"}
        return {"ok": False, "msg": f"Raspuns neasteptat HTTP {r.status_code}"}


def _normalize_full_row(row: dict, ticker: str) -> dict:
    """Normalizeaza un rand CSV/JSON v=152 la formatul intern."""
    def _g(*keys):
        for k in keys:
            v = row.get(k) or row.get(k.lower()) or row.get(k.upper())
            if v and v not in ("-", "", "N/A", "None"):
                return str(v).strip().strip('"')
        return ""

    return {
        "ticker":      ticker,
        "company":     _g("Company","company"),
        "sector":      _g("Sector","sector"),
        "industry":    _g("Industry","industry"),
        "country":     _g("Country","country"),
        "price":       _parse_num(_g("Price","price")),
        "change_pct":  _parse_num(_g("Change","change").replace("%","")),
        "volume":      _parse_vol(_g("Volume","volume")),
        "avg_volume":  _parse_vol(_g("Avg Volume","avg_volume","Average Volume")),
        "market_cap":  _parse_mcap(_g("Market Cap","market_cap","Mkt Cap")),
        "pe":          _parse_num(_g("P/E","pe")),
        "forward_pe":  _parse_num(_g("Forward P/E","forward_pe")),
        "pb":          _parse_num(_g("P/B","pb")),
        "ps":          _parse_num(_g("P/S","ps")),
        "eps":         _parse_num(_g("EPS (ttm)","eps_ttm","EPS")),
        "beta":        _parse_num(_g("Beta","beta")),
        "rsi14":       _parse_num(_g("RSI (14)","rsi14","RSI")),
        "rel_volume":  _parse_num(_g("Rel Volume","rel_volume","Relative Volume")),
        "sma20":       _g("SMA20","sma20"),
        "sma50":       _g("SMA50","sma50"),
        "sma200":      _g("SMA200","sma200"),
        "week52_high": _parse_num(_g("52W High","52w_high","High","week52_high")),
        "week52_low":  _parse_num(_g("52W Low","52w_low","Low","week52_low")),
        "atr14":       _parse_num(_g("ATR (14)","atr14","ATR")),
        "short_float": _parse_num(_g("Short Float","float_short","short_float").replace("%","")),
        "short_ratio": _parse_num(_g("Short Ratio","short_ratio")),
        "insider_own": _g("Insider Own","insider_own"),
        "inst_own":    _g("Inst Own","inst_own"),
        "roe":         _g("ROE","roe"),
        "roa":         _g("ROA","roa"),
        "roi":         _g("ROI","roi"),
        "gross_margin":_g("Gross Margin","gross_margin"),
        "oper_margin": _g("Oper. Margin","oper_margin"),
        "profit_margin":_g("Profit Margin","profit_margin"),
        "debt_eq":     _parse_num(_g("Debt/Eq","debt_eq")),
        "target_price":_parse_num(_g("Target Price","target_price")),
        "recom":       _parse_num(_g("Recom","recom")),
        "earnings_date":_g("Earnings","earnings_date"),
        "optionable":  _g("Optionable","optionable"),
        "shortable":   _g("Shortable","shortable"),
        "source":      "finviz_api",
    }



def _parse_export_csv(text: str, limit: int = 100) -> list[dict]:
    """
    Parseaza CSV-ul returnat de export.ashx.
    Header-ul e pe prima linie, toate valorile sunt separate cu virgula.
    """
    lines = text.strip().splitlines()
    if len(lines) < 2:
        return []
    headers = [h.strip().strip('"').lower().replace(" ", "_").replace("/","_").replace(".","")
               for h in lines[0].split(",")]
    results = []
    for line in lines[1:limit + 1]:
        if not line.strip():
            continue
        cols = _split_csv(line)
        if len(cols) < 2:
            continue
        row = {}
        for i, h in enumerate(headers):
            row[h] = cols[i].strip().strip('"') if i < len(cols) else ""
        tk = str(row.get("ticker", row.get("no", ""))).upper().strip()
        # Daca prima coloana e numarul de ordine, a doua e ticker-ul
        if tk.isdigit() and len(cols) > 1:
            tk = str(cols[1]).strip().strip('"').upper()
        if not tk or tk.isdigit():
            continue
        results.append(_normalize_full_row(row, tk))
    return results


def _split_csv(line: str) -> list[str]:
    """Split CSV cu suport pentru ghilimele."""
    import csv, io
    return next(csv.reader(io.StringIO(line)), [])


# ─────────────────────────────────────────────────────────────────────────────
#  SINGLETON
# ─────────────────────────────────────────────────────────────────────────────

_api_client: Optional[FinvizAPIClient] = None
_api_lock    = threading.Lock()

def get_api_client(config: dict) -> Optional[FinvizAPIClient]:
    global _api_client
    key = config.get("finviz_api_key", "").strip()
    if not key:
        return None
    with _api_lock:
        if _api_client is None or _api_client.key != key:
            _api_client = FinvizAPIClient(key)
    return _api_client

def reset_api_client():
    global _api_client
    with _api_lock:
        _api_client = None

# ── Wrapper-e publice care prefera API > scraper HTML ────────────────────────

def _best_scan(config_or_client, filters, sort="-change", limit=50) -> list[dict]:
    """Foloseste API daca e disponibil, altfel fallback la scraper HTML."""
    client = config_or_client if isinstance(config_or_client, FinvizAPIClient) else None
    if client:
        result = client.screener_full(filters=filters, sort=sort, limit=limit)
        if result:
            return result
        result = client.screener(filters=filters, sort=sort, limit=limit)
        if result:
            return result
    # Fallback HTML
    return fv_scan(filters=filters, sort=sort, limit=limit)


def register_fv_routes(app, cfg_func, require_admin_decorator):
    from flask import request, jsonify

    def _client():
        return get_api_client(cfg_func())

    # ── Screener (API daca e disponibil, altfel HTML) ─────────────────────────
    @app.route("/api/fv/scan")
    @require_admin_decorator
    def fv_scan_endpoint():
        scan_type = request.args.get("type", "momentum")
        limit     = min(int(request.args.get("limit", 30)), 100)
        full      = request.args.get("full", "0") == "1"  # full=1 → v=152 CSV
        cli       = _client()

        # Citeste criteriile utilizatorului din disk
        try:
            import json as _json, os as _os
            _crit_path = _os.path.join(_os.path.dirname(_os.path.abspath(__file__)),
                                       "data", "scanner_criteria.json")
            user_criteria = _json.load(open(_crit_path)) if _os.path.exists(_crit_path) else {}
        except Exception:
            user_criteria = {}

        fn_map = {
            "oversold":   lambda: fv_scan_oversold(limit=limit,  criteria=user_criteria),
            "momentum":   lambda: fv_scan_momentum(limit=limit,  criteria=user_criteria),
            "short":      lambda: fv_scan_short_squeeze(limit=limit, criteria=user_criteria),
            "overbought": lambda: fv_scan_overbought(limit=limit, criteria=user_criteria),
            "earnings":   lambda: fv_scan_earnings(limit=limit,  criteria=user_criteria),
            "gainers":    lambda: fv_scan_small_cap_gainers(limit=limit, criteria=user_criteria),
        }
        fn = fn_map.get(scan_type, fn_map["momentum"])

        # Daca avem API client si full mode → foloseste screener_full (65 col)
        if cli and full:
            filters = _criteria_filters_with_change(user_criteria,
                       user_criteria.get("premarket_gain_min", 15.0))
            results = cli.screener_full(filters=filters, sort="-change", limit=limit)
        elif cli:
            filters = _criteria_filters_with_change(user_criteria,
                       user_criteria.get("premarket_gain_min", 15.0))
            results = cli.screener(filters=filters, sort="-change", limit=limit)
            if not results:
                results = fn()
        else:
            results = fn()

        source = "finviz_api" if cli else "finviz_html"
        return jsonify({"ok": True, "results": results,
                        "count": len(results), "type": scan_type, "source": source})

    @app.route("/api/fv/scan/custom")
    @require_admin_decorator
    def fv_scan_custom_endpoint():
        results = fv_scan_custom(
            price_min  = float(request.args.get("price_min", 1)),
            price_max  = float(request.args.get("price_max", 500)),
            vol_min    = int(request.args.get("vol_min", 100_000)),
            rsi_max    = float(request.args.get("rsi_max", 0)) or None,
            rsi_min    = float(request.args.get("rsi_min", 0)) or None,
            cap        = request.args.get("cap", "cap_smallover"),
            change_min = float(request.args.get("change_min", 0)) or None,
            limit      = min(int(request.args.get("limit", 30)), 100),
        )
        return jsonify({"ok": True, "results": results, "count": len(results)})

    # ── Ticker detail ─────────────────────────────────────────────────────────
    @app.route("/api/fv/ticker/<symbol>")
    @require_admin_decorator
    def fv_ticker_endpoint(symbol):
        data = fv_ticker(symbol.upper())
        if data:
            return jsonify({"ok": True, "data": data})
        return jsonify({"ok": False, "msg": f"Simbol {symbol} negasit pe Finviz"})

    # ── API Key test ──────────────────────────────────────────────────────────
    @app.route("/api/fv/test_login")
    @require_admin_decorator
    def fv_test_login():
        c   = cfg_func()
        key = c.get("finviz_api_key", "").strip()
        if not key:
            return jsonify({
                "ok":   False,
                "msg":  "finviz_api_key nu e setat in config",
                "help": "Adauga finviz_api_key in Settings → FINVIZ"
            })
        reset_api_client()
        cli = get_api_client(c)
        res = cli.test_key() if cli else {"ok": False, "msg": "Eroare init client"}
        return jsonify(res)

    # ── Account info (din cheia API) ──────────────────────────────────────────
    @app.route("/api/fv/account")
    @require_admin_decorator
    def fv_account():
        c   = cfg_func()
        key = c.get("finviz_api_key", "").strip()
        if not key:
            return jsonify({"ok": False, "msg": "finviz_api_key neconfigurat"})
        cli = get_api_client(c)
        res = cli.test_key() if cli else {"ok": False, "msg": "Eroare"}
        return jsonify({"ok": res.get("ok"), "key_masked": key[:8]+"...", "msg": res.get("msg")})

    # ── CSV export complet (v=152) ────────────────────────────────────────────
    @app.route("/api/fv/csv")
    @require_admin_decorator
    def fv_csv_export():
        c         = cfg_func()
        cli       = _client()
        scan_type = request.args.get("type", "momentum")
        limit     = min(int(request.args.get("limit", 50)), 200)
        try:
            import json as _j2, os as _o2
            _cp2 = _o2.path.join(_o2.path.dirname(_o2.path.abspath(__file__)),
                                 "data", "scanner_criteria.json")
            user_crit2 = _j2.load(open(_cp2)) if _o2.path.exists(_cp2) else {}
        except Exception:
            user_crit2 = {}

        pg2     = user_crit2.get("premarket_gain_min", 15.0)
        filters = _criteria_filters_with_change(user_crit2, pg2)
        sort    = "-change"
        if cli:
            results = cli.screener_full(filters=filters, sort=sort, limit=limit)
            if results:
                return jsonify({"ok": True, "results": results,
                                "count": len(results), "source": "finviz_api_v152"})
        results = fv_scan(filters=filters, limit=limit)
        return jsonify({"ok": True, "results": results,
                        "count": len(results), "source": "finviz_html"})

    # ── Quote complet ─────────────────────────────────────────────────────────
    @app.route("/api/fv/quote/<symbol>")
    @require_admin_decorator
    def fv_quote_api(symbol):
        cli  = _client()
        data = cli.quote(symbol.upper()) if cli else fv_ticker(symbol.upper())
        if data:
            return jsonify({"ok": True, "data": data})
        return jsonify({"ok": False, "msg": f"{symbol} negasit"})

    # ── Debug ─────────────────────────────────────────────────────────────────
    @app.route("/api/fv/debug")
    @require_admin_decorator
    def fv_debug():
        c   = cfg_func()
        key = c.get("finviz_api_key", "").strip()
        cli = get_api_client(c)
        return jsonify({
            "ok":            True,
            "api_key_set":   bool(key),
            "api_key_masked": key[:8]+"..." if key else "",
            "mode":          "api" if cli else "html_scraper",
            "msg":           "API Key configurata" if cli else "Fara API Key — scraper HTML activ",
        })

    logger.info("[Finviz] Routes: /api/fv/scan, /api/fv/ticker, "
                "/api/fv/test_login, /api/fv/account, /api/fv/alerts, /api/fv/portfolio")
