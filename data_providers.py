#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
DATA_PROVIDERS.PY — Motor Multi-Provider v2 (Finnhub Technical)
================================================================
Combina mai multi provideri de date financiare cu fallback automat:

  Prioritate pret:       Yahoo Finance → Finnhub → FMP → Twelve Data → Polygon
  Prioritate fundamente: FMP → Finnhub → Yahoo Finance
  Insider trading:       Finnhub (singurul gratuit cu date insider)
  Indicatori tehnici:    Twelve Data (800/zi) → Finnhub /indicator (60 req/min) → calcul local
  News sentiment:        Finnhub

  NOTA v2: Alpha Vantage (25 req/zi) inlocuit cu Finnhub /indicator endpoint
           — acelasi API key existent, fara configurare suplimentara,
           limita de 60 req/min vs 25 req/ZI.

Integrare in server.py:
    from data_providers import DataProviderManager, get_provider_manager
    pm = get_provider_manager(cfg())
    price  = pm.get_price("AAPL")
    fund   = pm.get_fundamentals("AAPL")
    insider = pm.get_insider("AAPL")
    news   = pm.get_news("AAPL")

API Keys in config.json:
    finnhub_key    — finnhub.io (gratuit, 60 req/min) — RSI/MACD/BBands + quote + insider
    fmp_key        — financialmodelingprep.com (gratuit, 250 req/zi)
    twelvedata_key — twelvedata.com (gratuit, 800 req/zi) — indicatori tehnici prioritari

Toate apelurile sunt:
  - Thread-safe (threading.Lock per provider)
  - Cache 2 minute per (provider, ticker)
  - Timeout 8 secunde
  - Retry automat la 429/503 (max 2 retry, backoff 5s)
"""

import os
import json
import time
import logging
import threading
import requests
from datetime import datetime
from typing import Optional

logger = logging.getLogger("data_providers")

# ─────────────────────────────────────────────────────────────────────────────
#  Cache universal
# ─────────────────────────────────────────────────────────────────────────────
_CACHE_TTL   = 120   # secunde
_RETRY_SLEEP = 5     # secunde intre retry la 429
_TIMEOUT     = 8     # secunde timeout per cerere

_cache: dict[str, tuple[float, object]] = {}
_cache_lock = threading.Lock()

def _cache_get(key: str) -> Optional[object]:
    with _cache_lock:
        entry = _cache.get(key)
        if entry and time.time() - entry[0] < _CACHE_TTL:
            return entry[1]
    return None

def _cache_set(key: str, value: object):
    with _cache_lock:
        _cache[key] = (time.time(), value)

# ─────────────────────────────────────────────────────────────────────────────
#  HTTP helper cu retry
# ─────────────────────────────────────────────────────────────────────────────
def _http_get(url: str, params: dict = None, headers: dict = None,
              timeout: int = _TIMEOUT, max_retry: int = 2) -> Optional[dict]:
    """GET cu retry la 429/503 si timeout fix."""
    for attempt in range(max_retry + 1):
        try:
            r = requests.get(url, params=params, headers=headers,
                             timeout=timeout)
            if r.status_code == 429 or r.status_code == 503:
                if attempt < max_retry:
                    logger.debug(f"[HTTP] {r.status_code} la {url} — retry {attempt+1}")
                    time.sleep(_RETRY_SLEEP)
                    continue
                return None
            if r.status_code != 200:
                return None
            return r.json()
        except requests.exceptions.Timeout:
            logger.debug(f"[HTTP] Timeout {url}")
            return None
        except Exception as exc:
            logger.debug(f"[HTTP] Eroare {url}: {exc}")
            return None
    return None


# ─────────────────────────────────────────────────────────────────────────────
#  FINNHUB CLIENT
#  Gratuit: 60 req/min
#  Folosit pentru: pret real-time, insider trading, news sentiment, earnings
# ─────────────────────────────────────────────────────────────────────────────
class FinnhubClient:
    BASE = "https://finnhub.io/api/v1"
    _sem = threading.Semaphore(3)  # max 3 cereri simultane

    def __init__(self, api_key: str):
        self.key = api_key
        self._headers = {"X-Finnhub-Token": api_key}

    def _get(self, endpoint: str, params: dict = None) -> Optional[dict]:
        if not self.key:
            return None
        p = params or {}
        with self._sem:
            return _http_get(f"{self.BASE}/{endpoint}", params=p,
                             headers=self._headers)

    def get_quote(self, symbol: str) -> Optional[dict]:
        """Pret real-time: c=current, h=high, l=low, o=open, pc=prev_close"""
        cache_key = f"fh_quote_{symbol}"
        cached = _cache_get(cache_key)
        if cached is not None:
            return cached
        data = self._get("quote", {"symbol": symbol})
        if data and data.get("c", 0) > 0:
            result = {
                "price":      float(data["c"]),
                "high":       float(data.get("h", 0)),
                "low":        float(data.get("l", 0)),
                "open":       float(data.get("o", 0)),
                "prev_close": float(data.get("pc", 0)),
                "change":     float(data["c"]) - float(data.get("pc", 0)),
                "change_pct": round(
                    (float(data["c"]) - float(data.get("pc", 0))) /
                    float(data.get("pc", 1)) * 100, 2
                ),
                "source": "finnhub",
            }
            _cache_set(cache_key, result)
            return result
        return None

    def get_company_profile(self, symbol: str) -> Optional[dict]:
        """Date companie: sector, industrie, market cap, angajati"""
        cache_key = f"fh_profile_{symbol}"
        cached = _cache_get(cache_key)
        if cached is not None:
            return cached
        data = self._get("stock/profile2", {"symbol": symbol})
        if data and data.get("name"):
            _cache_set(cache_key, data)
        return data

    def get_insider_transactions(self, symbol: str) -> list:
        """
        Tranzactii insider (cumparari/vanzari directori, CEO, CFO).
        Returneaza lista de {name, transactionType, share, transactionPrice, date}
        """
        cache_key = f"fh_insider_{symbol}"
        cached = _cache_get(cache_key)
        if cached is not None:
            return cached
        data = self._get("stock/insider-transactions", {"symbol": symbol})
        result = []
        if data and isinstance(data.get("data"), list):
            for tx in data["data"][:20]:  # ultimele 20 tranzactii
                result.append({
                    "name":       tx.get("name", ""),
                    "action":     tx.get("transactionType", ""),
                    "shares":     tx.get("share", 0),
                    "price":      tx.get("transactionPrice", 0),
                    "date":       tx.get("transactionDate", ""),
                    "filing_date": tx.get("filingDate", ""),
                })
        _cache_set(cache_key, result)
        return result

    def get_insider_sentiment(self, symbol: str) -> Optional[dict]:
        """
        Scor sentiment insider agregat (mspr = Monthly Share Purchase Ratio).
        mspr > 0: cumparari nete (bullish insiders)
        mspr < 0: vanzari nete (bearish insiders)
        """
        cache_key = f"fh_insider_sent_{symbol}"
        cached = _cache_get(cache_key)
        if cached is not None:
            return cached
        data = self._get("stock/insider-sentiment", {"symbol": symbol})
        if data and isinstance(data.get("data"), list) and data["data"]:
            latest = data["data"][-1]
            result = {
                "mspr":     latest.get("mspr", 0),    # Monthly Share Purchase Ratio
                "change":   latest.get("change", 0),  # nr actiuni cumparate - vandute
                "year":     latest.get("year", ""),
                "month":    latest.get("month", ""),
                "signal":   "BULLISH" if latest.get("mspr", 0) > 0 else
                            "BEARISH" if latest.get("mspr", 0) < 0 else "NEUTRAL",
            }
            _cache_set(cache_key, result)
            return result
        return None

    def get_news_sentiment(self, symbol: str) -> Optional[dict]:
        """
        Sentiment stiri (buzz score + bearish/bullish score).
        """
        cache_key = f"fh_news_sent_{symbol}"
        cached = _cache_get(cache_key)
        if cached is not None:
            return cached
        data = self._get("news-sentiment", {"symbol": symbol})
        if data and data.get("buzz"):
            result = {
                "buzz_score":     data["buzz"].get("buzz", 0),
                "articles_week":  data["buzz"].get("weeklyAverage", 0),
                "bearish_pct":    data["sentiment"].get("bearishPercent", 0),
                "bullish_pct":    data["sentiment"].get("bullishPercent", 0),
                "score":          data.get("companyNewsScore", 0),
                "sector_avg":     data.get("sectorAverageBullishPercent", 0),
                "source": "finnhub",
            }
            _cache_set(cache_key, result)
            return result
        return None

    def get_earnings_calendar(self, symbol: str) -> Optional[dict]:
        """Urmatorul earnings report (data + EPS asteptat)."""
        cache_key = f"fh_earnings_{symbol}"
        cached = _cache_get(cache_key)
        if cached is not None:
            return cached
        # Cauta in urmatorii 30 zile
        from_d = datetime.now().strftime("%Y-%m-%d")
        to_d   = datetime.fromtimestamp(time.time() + 86400 * 30).strftime("%Y-%m-%d")
        data = self._get("calendar/earnings",
                         {"symbol": symbol, "from": from_d, "to": to_d})
        if data and data.get("earningsCalendar"):
            next_e = data["earningsCalendar"][0]
            result = {
                "date":         next_e.get("date", ""),
                "eps_estimate":  next_e.get("epsEstimate"),
                "eps_actual":    next_e.get("epsActual"),
                "revenue_est":   next_e.get("revenueEstimate"),
                "source": "finnhub",
            }
            _cache_set(cache_key, result)
            return result
        return None

    def get_basic_financials(self, symbol: str) -> Optional[dict]:
        """Metrici financiare de baza: P/E, P/B, ROE, debt/equity etc."""
        cache_key = f"fh_fin_{symbol}"
        cached = _cache_get(cache_key)
        if cached is not None:
            return cached
        data = self._get("stock/metric", {"symbol": symbol, "metric": "all"})
        if data and data.get("metric"):
            m = data["metric"]
            result = {
                "pe_ttm":           m.get("peTTM"),
                "pb_annual":        m.get("pbAnnual"),
                "roe_ttm":          m.get("roeTTM"),
                "roa_ttm":          m.get("roaTTM"),
                "debt_equity":      m.get("totalDebt/totalEquityAnnual"),
                "current_ratio":    m.get("currentRatioAnnual"),
                "revenue_growth_3y": m.get("revenueGrowth3Y"),
                "eps_growth_3y":    m.get("epsGrowth3Y"),
                "week52_high":      m.get("52WeekHigh"),
                "week52_low":       m.get("52WeekLow"),
                "source": "finnhub",
            }
            _cache_set(cache_key, result)
            return result
        return None

    # ── Indicatori Tehnici via /indicator (60 req/min gratuit) ───────────────

    def _get_indicator(self, symbol: str, indicator: str,
                       resolution: str = "D", extra_params: dict = None) -> Optional[dict]:
        """
        Apeleaza endpoint-ul Finnhub /indicator.
        resolution: 1, 5, 15, 30, 60, D, W, M
        Returneaza raspunsul complet daca status == 'ok'.
        """
        now_ts  = int(time.time())
        from_ts = now_ts - 86400 * 120  # 120 zile inapoi
        params  = {
            "symbol":     symbol,
            "resolution": resolution,
            "from":       from_ts,
            "to":         now_ts,
            "indicator":  indicator,
        }
        if extra_params:
            params.update(extra_params)
        data = self._get("indicator", params)
        if data and data.get("s") == "ok":
            return data
        return None

    def get_rsi(self, symbol: str, resolution: str = "D",
                period: int = 14) -> Optional[float]:
        """RSI via Finnhub /indicator — 60 req/min, fara limita zilnica."""
        cache_key = f"fh_rsi_{symbol}_{resolution}_{period}"
        cached = _cache_get(cache_key)
        if cached is not None:
            return cached
        data = self._get_indicator(symbol, "rsi", resolution,
                                   {"timeperiod": period})
        if data and data.get("rsi"):
            vals = [v for v in data["rsi"] if v is not None]
            if vals:
                result = round(float(vals[-1]), 2)
                _cache_set(cache_key, result)
                return result
        return None

    def get_macd(self, symbol: str, resolution: str = "D") -> Optional[dict]:
        """MACD (linie, semnal, histograma) via Finnhub /indicator."""
        cache_key = f"fh_macd_{symbol}_{resolution}"
        cached = _cache_get(cache_key)
        if cached is not None:
            return cached
        data = self._get_indicator(symbol, "macd", resolution,
                                   {"fastperiod": 12, "slowperiod": 26,
                                    "signalperiod": 9})
        if data and data.get("macd") and data.get("macdSignal"):
            macds   = [v for v in data["macd"] if v is not None]
            signals = [v for v in data["macdSignal"] if v is not None]
            hists   = [v for v in (data.get("macdHist") or []) if v is not None]
            if macds and signals:
                m = float(macds[-1])
                s = float(signals[-1])
                result = {
                    "macd":      round(m, 4),
                    "signal":    round(s, 4),
                    "histogram": round(float(hists[-1]), 4) if hists else round(m - s, 4),
                    "bullish":   m > s,
                    "source":    "finnhub",
                }
                _cache_set(cache_key, result)
                return result
        return None

    def get_bbands(self, symbol: str, resolution: str = "D",
                   period: int = 20) -> Optional[dict]:
        """Bollinger Bands (upper, middle, lower) via Finnhub /indicator."""
        cache_key = f"fh_bb_{symbol}_{resolution}_{period}"
        cached = _cache_get(cache_key)
        if cached is not None:
            return cached
        data = self._get_indicator(symbol, "bbands", resolution,
                                   {"timeperiod": period,
                                    "nbdevup": 2, "nbdevdn": 2})
        if data and data.get("upperband") and data.get("lowerband"):
            uppers  = [v for v in data["upperband"] if v is not None]
            middles = [v for v in (data.get("middleband") or []) if v is not None]
            lowers  = [v for v in data["lowerband"] if v is not None]
            if uppers and lowers:
                result = {
                    "upper":  round(float(uppers[-1]),  4),
                    "middle": round(float(middles[-1]), 4) if middles else None,
                    "lower":  round(float(lowers[-1]),  4),
                    "source": "finnhub",
                }
                _cache_set(cache_key, result)
                return result
        return None

    def get_stoch(self, symbol: str, resolution: str = "D") -> Optional[dict]:
        """Stochastic Oscillator (%K, %D) via Finnhub /indicator."""
        cache_key = f"fh_stoch_{symbol}_{resolution}"
        cached = _cache_get(cache_key)
        if cached is not None:
            return cached
        data = self._get_indicator(symbol, "stoch", resolution,
                                   {"fastkperiod": 14, "slowdperiod": 3,
                                    "slowkperiod": 3})
        if data and data.get("slowk") and data.get("slowd"):
            ks = [v for v in data["slowk"] if v is not None]
            ds = [v for v in data["slowd"] if v is not None]
            if ks and ds:
                result = {
                    "k":      round(float(ks[-1]), 2),
                    "d":      round(float(ds[-1]), 2),
                    "signal": "OVERBOUGHT" if ks[-1] > 80 else
                              "OVERSOLD"   if ks[-1] < 20 else "NEUTRAL",
                    "source": "finnhub",
                }
                _cache_set(cache_key, result)
                return result
        return None

    def get_atr(self, symbol: str, resolution: str = "D",
                period: int = 14) -> Optional[float]:
        """ATR (Average True Range) via Finnhub /indicator."""
        cache_key = f"fh_atr_{symbol}_{resolution}_{period}"
        cached = _cache_get(cache_key)
        if cached is not None:
            return cached
        data = self._get_indicator(symbol, "atr", resolution,
                                   {"timeperiod": period})
        if data and data.get("atr"):
            vals = [v for v in data["atr"] if v is not None]
            if vals:
                result = round(float(vals[-1]), 4)
                _cache_set(cache_key, result)
                return result
        return None

    def get_ema(self, symbol: str, resolution: str = "D",
                period: int = 20) -> Optional[float]:
        """EMA via Finnhub /indicator."""
        cache_key = f"fh_ema_{symbol}_{resolution}_{period}"
        cached = _cache_get(cache_key)
        if cached is not None:
            return cached
        data = self._get_indicator(symbol, "ema", resolution,
                                   {"timeperiod": period})
        if data and data.get("ema"):
            vals = [v for v in data["ema"] if v is not None]
            if vals:
                result = round(float(vals[-1]), 4)
                _cache_set(cache_key, result)
                return result
        return None

    def get_sma(self, symbol: str, resolution: str = "D",
                period: int = 50) -> Optional[float]:
        """SMA via Finnhub /indicator."""
        cache_key = f"fh_sma_{symbol}_{resolution}_{period}"
        cached = _cache_get(cache_key)
        if cached is not None:
            return cached
        data = self._get_indicator(symbol, "sma", resolution,
                                   {"timeperiod": period})
        if data and data.get("sma"):
            vals = [v for v in data["sma"] if v is not None]
            if vals:
                result = round(float(vals[-1]), 4)
                _cache_set(cache_key, result)
                return result
        return None


# ─────────────────────────────────────────────────────────────────────────────
#  FINANCIAL MODELING PREP (FMP) CLIENT
#  Gratuit: 250 req/zi
#  Folosit pentru: fundamentale detaliate, rații financiare, income statement
# ─────────────────────────────────────────────────────────────────────────────
class FMPClient:
    BASE  = "https://financialmodelingprep.com/api/v3"
    BASE4 = "https://financialmodelingprep.com/api/v4"
    _sem  = threading.Semaphore(2)

    def __init__(self, api_key: str):
        self.key = api_key
        self._plan_ok: Optional[bool] = None  # None=necunoscut, True=ok, False=401/403

    def _get(self, endpoint: str, params: dict = None,
             base: str = None) -> Optional[object]:
        if not self.key:
            return None
        if self._plan_ok is False:
            return None   # plan invalid, nu mai incerca
        p = {"apikey": self.key, **(params or {})}
        url = f"{base or self.BASE}/{endpoint}"
        with self._sem:
            try:
                import requests as _rq
                r = _rq.get(url, params=p, timeout=8)
                if r.status_code in (401, 403):
                    self._plan_ok = False
                    logger.warning(
                        f"[FMP] HTTP {r.status_code} — cheia invalida sau plan insufficient"
                    )
                    return None
                if r.status_code == 429:
                    logger.debug("[FMP] rate limit — asteapta")
                    time.sleep(3)
                    return None
                if r.status_code != 200:
                    return None
                self._plan_ok = True
                return r.json()
            except Exception as exc:
                logger.debug(f"[FMP] {endpoint}: {exc}")
                return None

    def get_quote(self, symbol: str) -> Optional[dict]:
        """Pret + market cap + volume. Incearca /quote-short daca /quote esueaza."""
        cache_key = f"fmp_quote_{symbol}"
        cached = _cache_get(cache_key)
        if cached is not None:
            return cached
        # Incearca /quote (plan standard)
        data = self._get(f"quote/{symbol}")
        if data and isinstance(data, list) and data:
            q = data[0]
            result = {
                "price":       float(q.get("price", 0)),
                "change":      float(q.get("change", 0)),
                "change_pct":  float(q.get("changesPercentage", 0)),
                "market_cap":  q.get("marketCap"),
                "volume":      q.get("volume"),
                "avg_volume":  q.get("avgVolume"),
                "pe":          q.get("pe"),
                "eps":         q.get("eps"),
                "week52_high": q.get("yearHigh"),
                "week52_low":  q.get("yearLow"),
                "source":      "fmp",
            }
            _cache_set(cache_key, result)
            return result

        # Fallback: /quote-short (disponibil pe plan free)
        data2 = self._get(f"quote-short/{symbol}")
        if data2 and isinstance(data2, list) and data2:
            q2 = data2[0]
            price = float(q2.get("price", 0))
            if price > 0:
                result = {
                    "price":      price,
                    "change":     float(q2.get("change", 0) or 0),
                    "change_pct": float(q2.get("changesPercentage", 0) or 0),
                    "volume":     q2.get("volume"),
                    "source":     "fmp_short",
                }
                _cache_set(cache_key, result)
                return result
        return None

    def get_key_metrics(self, symbol: str) -> Optional[dict]:
        """
        Metrici financiare cheie: P/E, P/B, P/S, EV/EBITDA, debt/equity,
        ROE, ROA, free cash flow yield, current ratio.
        """
        cache_key = f"fmp_metrics_{symbol}"
        cached = _cache_get(cache_key)
        if cached is not None:
            return cached
        data = self._get(f"key-metrics-ttm/{symbol}")
        if data and isinstance(data, list) and data:
            m = data[0]
            result = {
                "pe_ttm":            m.get("peRatioTTM"),
                "pb_ttm":            m.get("pbRatioTTM"),
                "ps_ttm":            m.get("priceToSalesRatioTTM"),
                "ev_ebitda":         m.get("enterpriseValueOverEBITDATTM"),
                "debt_equity":       m.get("debtToEquityTTM"),
                "roe":               m.get("roeTTM"),
                "roa":               m.get("returnOnAssetsTTM"),
                "roic":              m.get("roicTTM"),
                "current_ratio":     m.get("currentRatioTTM"),
                "fcf_yield":         m.get("freeCashFlowYieldTTM"),
                "gross_margin":      m.get("grossProfitMarginTTM"),
                "net_margin":        m.get("netProfitMarginTTM"),
                "revenue_per_share": m.get("revenuePerShareTTM"),
                "earnings_yield":    m.get("earningsYieldTTM"),
                "source": "fmp",
            }
            _cache_set(cache_key, result)
            return result
        return None

    def get_financial_growth(self, symbol: str) -> Optional[dict]:
        """Rate de crestere: revenue, net income, EPS, free cash flow."""
        cache_key = f"fmp_growth_{symbol}"
        cached = _cache_get(cache_key)
        if cached is not None:
            return cached
        data = self._get(f"financial-growth/{symbol}", {"limit": 1})
        if data and isinstance(data, list) and data:
            g = data[0]
            result = {
                "revenue_growth":     g.get("revenueGrowth"),
                "net_income_growth":  g.get("netIncomeGrowth"),
                "eps_growth":         g.get("epsgrowth"),
                "fcf_growth":         g.get("freeCashFlowGrowth"),
                "dividend_growth":    g.get("dividendsperShareGrowth"),
                "operating_cf_growth": g.get("operatingCashFlowGrowth"),
                "source": "fmp",
            }
            _cache_set(cache_key, result)
            return result
        return None

    def get_income_statement(self, symbol: str) -> Optional[dict]:
        """Ultimul income statement: revenue, gross profit, net income, EPS."""
        cache_key = f"fmp_income_{symbol}"
        cached = _cache_get(cache_key)
        if cached is not None:
            return cached
        data = self._get(f"income-statement/{symbol}", {"limit": 1})
        if data and isinstance(data, list) and data:
            s = data[0]
            result = {
                "date":           s.get("date"),
                "revenue":        s.get("revenue"),
                "gross_profit":   s.get("grossProfit"),
                "net_income":     s.get("netIncome"),
                "ebitda":         s.get("ebitda"),
                "eps":            s.get("eps"),
                "eps_diluted":    s.get("epsdiluted"),
                "gross_margin":   round(
                    s["grossProfit"] / s["revenue"] * 100, 2
                ) if s.get("revenue") and s.get("grossProfit") else None,
                "source": "fmp",
            }
            _cache_set(cache_key, result)
            return result
        return None

    def get_analyst_rating(self, symbol: str) -> Optional[dict]:
        """Ratinguri analist: BUY/HOLD/SELL + tinta de pret."""
        cache_key = f"fmp_rating_{symbol}"
        cached = _cache_get(cache_key)
        if cached is not None:
            return cached
        data = self._get(f"analyst-stock-recommendations/{symbol}", {"limit": 1})
        if data and isinstance(data, list) and data:
            r = data[0]
            result = {
                "buy":           r.get("analystRatingsbuy", 0),
                "hold":          r.get("analystRatingsHold", 0),
                "sell":          r.get("analystRatingsSell", 0),
                "strong_buy":    r.get("analystRatingsStrongBuy", 0),
                "strong_sell":   r.get("analystRatingsStrongSell", 0),
                "consensus":     r.get("analystRatingsStrongBuy", 0) +
                                 r.get("analystRatingsbuy", 0),  # pozitive
                "source": "fmp",
            }
            _cache_set(cache_key, result)
            return result
        return None


# ─────────────────────────────────────────────────────────────────────────────
#  TWELVE DATA CLIENT
#  Gratuit: 800 req/zi, 8 req/min — cel mai bun free tier pentru indicatori
#  Documentatie: https://twelvedata.com/docs
#  API Key la: https://twelvedata.com/register (free, fara card)
# ─────────────────────────────────────────────────────────────────────────────
class TwelveDataClient:
    BASE = "https://api.twelvedata.com"
    _sem = threading.Semaphore(2)  # max 2 cereri simultane

    def __init__(self, api_key: str):
        self.key = str(api_key or "").strip()
        self._plan_ok: Optional[bool] = None

    def _get(self, endpoint: str, params: dict = None) -> Optional[dict]:
        if not self.key or self._plan_ok is False:
            return None
        p = {"apikey": self.key, **(params or {})}
        with self._sem:
            time.sleep(0.2)   # 8 req/min free → ~7.5s intre cereri; 0.2s e conservator
            data = _http_get(f"{self.BASE}/{endpoint}", params=p)
        if not data:
            return None
        # Detecta erori API
        code = str(data.get("code", "") or data.get("status", "")).lower()
        msg  = str(data.get("message", "") or data.get("error", "")).lower()
        if "api limit" in msg or "quota" in msg or code in ("400", "429"):
            logger.warning(f"[TwelveData] rate/quota: {msg[:100]}")
            return None
        if "invalid api" in msg or "no api" in msg or code in ("401", "403"):
            self._plan_ok = False
            logger.warning(f"[TwelveData] cheie invalida: {msg[:100]}")
            return None
        self._plan_ok = True
        return data

    def get_quote(self, symbol: str) -> Optional[dict]:
        """Pret curent + volum + change%."""
        cache_key = f"td_quote_{symbol}"
        cached = _cache_get(cache_key)
        if cached is not None:
            return cached
        data = self._get("price", {"symbol": symbol})
        if not data or not data.get("price"):
            return None
        price = float(data["price"])
        if price <= 0:
            return None
        # Preia si quote complet pentru change%
        q = self._get("quote", {"symbol": symbol})
        result = {
            "price":      price,
            "change":     float((q or {}).get("change", 0) or 0),
            "change_pct": float((q or {}).get("percent_change", 0) or 0),
            "volume":     (q or {}).get("volume"),
            "prev_close": float((q or {}).get("previous_close", 0) or 0),
            "open":       float((q or {}).get("open", 0) or 0),
            "high":       float((q or {}).get("high", 0) or 0),
            "low":        float((q or {}).get("low", 0) or 0),
            "source":     "twelvedata",
        }
        _cache_set(cache_key, result)
        return result

    def get_rsi(self, symbol: str, interval: str = "1day",
                period: int = 14) -> Optional[float]:
        """RSI calculat server-side de Twelve Data."""
        cache_key = f"td_rsi_{symbol}_{interval}_{period}"
        cached = _cache_get(cache_key)
        if cached is not None:
            return cached
        data = self._get("rsi", {
            "symbol": symbol, "interval": interval,
            "time_period": period, "outputsize": 1,
        })
        if data and "values" in data:
            vals = data["values"]
            if vals:
                val = float(vals[0].get("rsi", 0) or 0)
                if val > 0:
                    _cache_set(cache_key, val)
                    return round(val, 2)
        return None

    def get_macd(self, symbol: str, interval: str = "1day") -> Optional[dict]:
        """MACD (12,26,9)."""
        cache_key = f"td_macd_{symbol}_{interval}"
        cached = _cache_get(cache_key)
        if cached is not None:
            return cached
        data = self._get("macd", {
            "symbol": symbol, "interval": interval,
            "fast_period": 12, "slow_period": 26, "signal_period": 9,
            "outputsize": 1,
        })
        if data and "values" in data and data["values"]:
            v = data["values"][0]
            result = {
                "macd":      float(v.get("macd", 0) or 0),
                "signal":    float(v.get("macd_signal", 0) or 0),
                "histogram": float(v.get("macd_hist", 0) or 0),
                "bullish":   float(v.get("macd", 0) or 0) > float(v.get("macd_signal", 0) or 0),
                "source":    "twelvedata",
            }
            _cache_set(cache_key, result)
            return result
        return None

    def get_bbands(self, symbol: str, interval: str = "1day",
                   period: int = 20) -> Optional[dict]:
        """Bollinger Bands."""
        cache_key = f"td_bb_{symbol}_{interval}_{period}"
        cached = _cache_get(cache_key)
        if cached is not None:
            return cached
        data = self._get("bbands", {
            "symbol": symbol, "interval": interval,
            "time_period": period, "outputsize": 1,
        })
        if data and "values" in data and data["values"]:
            v = data["values"][0]
            result = {
                "upper":  float(v.get("upper_band", 0) or 0),
                "middle": float(v.get("middle_band", 0) or 0),
                "lower":  float(v.get("lower_band", 0) or 0),
                "source": "twelvedata",
            }
            if result["upper"] > 0:
                _cache_set(cache_key, result)
                return result
        return None

    def get_stoch(self, symbol: str, interval: str = "1day") -> Optional[dict]:
        """Stochastic Oscillator K/D."""
        cache_key = f"td_stoch_{symbol}_{interval}"
        cached = _cache_get(cache_key)
        if cached is not None:
            return cached
        data = self._get("stoch", {
            "symbol": symbol, "interval": interval, "outputsize": 1,
        })
        if data and "values" in data and data["values"]:
            v = data["values"][0]
            result = {
                "k":      float(v.get("slow_k", 0) or 0),
                "d":      float(v.get("slow_d", 0) or 0),
                "source": "twelvedata",
            }
            _cache_set(cache_key, result)
            return result
        return None

    def get_atr(self, symbol: str, interval: str = "1day",
                period: int = 14) -> Optional[float]:
        """Average True Range."""
        cache_key = f"td_atr_{symbol}_{interval}_{period}"
        cached = _cache_get(cache_key)
        if cached is not None:
            return cached
        data = self._get("atr", {
            "symbol": symbol, "interval": interval,
            "time_period": period, "outputsize": 1,
        })
        if data and "values" in data and data["values"]:
            val = float(data["values"][0].get("atr", 0) or 0)
            if val > 0:
                _cache_set(cache_key, val)
                return round(val, 4)
        return None

    def get_all_indicators(self, symbol: str) -> dict:
        """Preia RSI + MACD + BB + Stoch + ATR intr-un singur apel compozit."""
        result = {"ticker": symbol, "source": "twelvedata", "available": False}
        try:
            rsi = self.get_rsi(symbol)
            if rsi is not None:
                result["rsi"] = rsi
                result["rsi_signal"] = "OVERBOUGHT" if rsi > 70 else (
                    "OVERSOLD" if rsi < 30 else "NEUTRAL")
                result["available"] = True
            macd = self.get_macd(symbol)
            if macd:
                result["macd"]           = macd["macd"]
                result["macd_signal"]    = macd["signal"]
                result["macd_hist"]      = macd["histogram"]
                result["macd_bullish"]   = macd["bullish"]
            bb = self.get_bbands(symbol)
            if bb:
                result["bb_upper"]   = bb["upper"]
                result["bb_middle"]  = bb["middle"]
                result["bb_lower"]   = bb["lower"]
            stoch = self.get_stoch(symbol)
            if stoch:
                result["stoch_k"] = stoch["k"]
                result["stoch_d"] = stoch["d"]
            atr = self.get_atr(symbol)
            if atr:
                result["atr"] = atr
        except Exception as e:
            logger.debug(f"[TwelveData] {symbol} indicators: {e}")
        return result


# ─────────────────────────────────────────────────────────────────────────────
#  POLYGON.IO CLIENT
#  Gratuit: 5 req/min, date delayed 15min pentru US equities
#  Plan Starter $29/luna: real-time, unlimited req
#  Documentatie: https://polygon.io/docs
#  API Key la: https://polygon.io (free plan disponibil)
# ─────────────────────────────────────────────────────────────────────────────
class PolygonClient:
    BASE = "https://api.polygon.io"
    _sem = threading.Semaphore(2)

    def __init__(self, api_key: str):
        self.key = str(api_key or "").strip()
        self._plan_ok: Optional[bool] = None

    def _get(self, endpoint: str, params: dict = None) -> Optional[dict]:
        if not self.key or self._plan_ok is False:
            return None
        p = {"apiKey": self.key, **(params or {})}
        with self._sem:
            time.sleep(0.3)   # 5 req/min free = 12s intre req; 0.3s min
            data = _http_get(f"{self.BASE}{endpoint}", params=p)
        if not data:
            return None
        status = str(data.get("status", "")).upper()
        if status in ("ERROR", "FORBIDDEN", "NOT_AUTHORIZED"):
            self._plan_ok = False
            logger.warning(f"[Polygon] eroare: {data.get('error','')}")
            return None
        if status == "OK" or data.get("results") is not None:
            self._plan_ok = True
        return data

    def get_quote(self, symbol: str) -> Optional[dict]:
        """Pret curent (snapshot + previous close)."""
        cache_key = f"poly_quote_{symbol}"
        cached = _cache_get(cache_key)
        if cached is not None:
            return cached
        # Snapshot endpoint (real-time pe plan platit, delayed pe free)
        data = self._get(f"/v2/snapshot/locale/us/markets/stocks/tickers/{symbol}")
        if data and data.get("ticker"):
            t   = data["ticker"]
            day = t.get("day", {})
            prev = t.get("prevDay", {})
            price = float(day.get("c") or t.get("lastTrade", {}).get("p") or 0)
            prev_c = float(prev.get("c", 0) or 0)
            if price > 0:
                change = round(price - prev_c, 4) if prev_c else 0
                chg_pct = round((change / prev_c) * 100, 2) if prev_c else 0
                result = {
                    "price":      price,
                    "change":     change,
                    "change_pct": chg_pct,
                    "volume":     day.get("v"),
                    "open":       float(day.get("o", 0) or 0),
                    "high":       float(day.get("h", 0) or 0),
                    "low":        float(day.get("l", 0) or 0),
                    "prev_close": prev_c,
                    "vwap":       float(day.get("vw", 0) or 0),
                    "source":     "polygon",
                }
                _cache_set(cache_key, result)
                return result
        # Fallback: previous close endpoint
        data2 = self._get(f"/v2/aggs/ticker/{symbol}/prev")
        if data2 and data2.get("results"):
            r = data2["results"][0]
            price = float(r.get("c", 0) or 0)
            if price > 0:
                result = {
                    "price":      price,
                    "change":     0.0,
                    "change_pct": 0.0,
                    "volume":     r.get("v"),
                    "open":       float(r.get("o", 0) or 0),
                    "high":       float(r.get("h", 0) or 0),
                    "low":        float(r.get("l", 0) or 0),
                    "source":     "polygon_prev",
                }
                _cache_set(cache_key, result)
                return result
        return None

    def get_ticker_details(self, symbol: str) -> Optional[dict]:
        """Detalii ticker: market cap, shares outstanding, sector."""
        cache_key = f"poly_details_{symbol}"
        cached = _cache_get(cache_key)
        if cached is not None:
            return cached
        data = self._get(f"/v3/reference/tickers/{symbol}")
        if data and data.get("results"):
            r = data["results"]
            result = {
                "market_cap":         r.get("market_cap"),
                "shares_outstanding": r.get("share_class_shares_outstanding"),
                "sector":             r.get("sic_description"),
                "exchange":           r.get("primary_exchange"),
                "description":        (r.get("description") or "")[:500],
                "source":             "polygon",
            }
            _cache_set(cache_key, result)
            return result
        return None

    def get_aggregates(self, symbol: str, days: int = 30,
                       timespan: str = "day") -> Optional[list]:
        """Date OHLCV istorice (max 2 ani pe free, unlimited pe paid)."""
        from datetime import date, timedelta
        end   = date.today().isoformat()
        start = (date.today() - timedelta(days=days)).isoformat()
        data  = self._get(
            f"/v2/aggs/ticker/{symbol}/range/1/{timespan}/{start}/{end}",
            {"adjusted": "true", "sort": "asc", "limit": days + 5}
        )
        if data and data.get("results"):
            return [
                {
                    "date":   r.get("t"),
                    "open":   float(r.get("o", 0)),
                    "high":   float(r.get("h", 0)),
                    "low":    float(r.get("l", 0)),
                    "close":  float(r.get("c", 0)),
                    "volume": r.get("v"),
                    "vwap":   float(r.get("vw", 0) or 0),
                }
                for r in data["results"]
            ]
        return None


# ─────────────────────────────────────────────────────────────────────────────
#  DATA PROVIDER MANAGER — orchestreaza toti providerii
# ─────────────────────────────────────────────────────────────────────────────
class DataProviderManager:
    """
    Orchestreaza mai multi provideri de date cu fallback automat.

    Folosire:
        pm = DataProviderManager(config_dict)
        price = pm.get_price("AAPL")
        fund  = pm.get_fundamentals("AAPL")
        ins   = pm.get_insider_summary("AAPL")
        ind   = pm.get_indicators("AAPL")
        news  = pm.get_news_sentiment("AAPL")
        full  = pm.get_full_ticker_data("AAPL")
    """

    def __init__(self, config: dict):
        fh_key   = config.get("finnhub_key", "")
        fmp_key  = config.get("fmp_key", "")
        td_key   = config.get("twelvedata_key", "")
        poly_key = config.get("polygon_key", "")

        self.finnhub    = FinnhubClient(fh_key)    if fh_key   else None
        self.fmp        = FMPClient(fmp_key)       if fmp_key  else None
        self.twelvedata = TwelveDataClient(td_key) if td_key   else None
        self.polygon    = PolygonClient(poly_key)  if poly_key else None

        # self.av = Finnhub: indicatorii tehnici sunt acum in FinnhubClient
        # (60 req/min vs AV 25/zi) — API drop-in compatibil
        self.av = self.finnhub

        self._status = {
            "finnhub":    bool(fh_key),
            "fmp":        bool(fmp_key),
            "twelvedata": bool(td_key),
            "polygon":    bool(poly_key),
            "yfinance":   True,
        }
        logger.info(
            "[DataProviders] Activi: %s",
            ", ".join(k for k, v in self._status.items() if v)
        )

    def get_status(self) -> dict:
        return dict(self._status)

    # ── Pret: YF (primar) → Finnhub → FMP → Twelve Data → Polygon ─────────────

    def get_price(self, symbol: str, yf_func=None) -> Optional[dict]:
        """
        Returneaza pretul din cel mai rapid provider disponibil.
        yf_func: functia get_price() din server.py (YF + AV deja implementate)
        """
        # 1. Yahoo Finance (primar — deja implementat in server.py)
        if yf_func:
            try:
                data = yf_func(symbol)
                if data and data.get("price", 0) > 0:
                    return data
            except Exception as exc:
                logger.debug(f"[DP] YF eroare {symbol}: {exc}")

        # 2. Finnhub fallback
        if self.finnhub:
            try:
                data = self.finnhub.get_quote(symbol)
                if data and data.get("price", 0) > 0:
                    return data
            except Exception as exc:
                logger.debug(f"[DP] Finnhub pret eroare {symbol}: {exc}")

        # 3. FMP fallback
        if self.fmp:
            try:
                data = self.fmp.get_quote(symbol)
                if data and data.get("price", 0) > 0:
                    return data
            except Exception as exc:
                logger.debug(f"[DP] FMP pret eroare {symbol}: {exc}")

        # 4. Twelve Data fallback (800 req/zi gratuit)
        if self.twelvedata:
            try:
                data = self.twelvedata.get_quote(symbol)
                if data and data.get("price", 0) > 0:
                    return data
            except Exception as exc:
                logger.debug(f"[DP] TwelveData pret eroare {symbol}: {exc}")

        # 5. Polygon fallback (5 req/min gratuit, delayed 15min)
        if self.polygon:
            try:
                data = self.polygon.get_quote(symbol)
                if data and data.get("price", 0) > 0:
                    return data
            except Exception as exc:
                logger.debug(f"[DP] Polygon pret eroare {symbol}: {exc}")

        # (Alpha Vantage eliminat — fallback de pret acoperit de Finnhub/FMP/TwelveData)

        return None

    # ── Fundamentale: FMP (primar) → Finnhub → YF ────────────────────────────

    def get_fundamentals(self, symbol: str) -> dict:
        """
        Combina fundamentalele din FMP (primar) si Finnhub (fallback).
        Returneaza dict unificat cu toate metricile disponibile.
        """
        result = {"ticker": symbol, "sources": []}

        # FMP — cel mai complet pentru fundamentale US
        if self.fmp:
            try:
                metrics = self.fmp.get_key_metrics(symbol)
                if metrics:
                    result.update(metrics)
                    result["sources"].append("fmp")
                growth = self.fmp.get_financial_growth(symbol)
                if growth:
                    result.update({f"growth_{k}": v for k, v in growth.items()
                                   if k != "source"})
                income = self.fmp.get_income_statement(symbol)
                if income:
                    result["revenue"]      = income.get("revenue")
                    result["net_income"]   = income.get("net_income")
                    result["ebitda"]       = income.get("ebitda")
                    result["gross_margin"] = income.get("gross_margin")
                analyst = self.fmp.get_analyst_rating(symbol)
                if analyst:
                    result["analyst_buy"]  = analyst.get("buy", 0)
                    result["analyst_hold"] = analyst.get("hold", 0)
                    result["analyst_sell"] = analyst.get("sell", 0)
                    result["sources"].append("fmp_analyst")
            except Exception as exc:
                logger.debug(f"[DP] FMP fundamentale eroare {symbol}: {exc}")

        # Finnhub — completare cu metrici lipsa
        if self.finnhub:
            try:
                fin = self.finnhub.get_basic_financials(symbol)
                if fin:
                    # Nu suprascrie datele FMP deja existente
                    for k, v in fin.items():
                        if k not in result or result[k] is None:
                            result[k] = v
                    if "finnhub" not in result["sources"]:
                        result["sources"].append("finnhub_fin")
                profile = self.finnhub.get_company_profile(symbol)
                if profile:
                    result["company_name"] = profile.get("name")
                    result["sector"]       = profile.get("finnhubIndustry")
                    result["country"]      = profile.get("country")
                    result["employees"]    = profile.get("employeeTotal")
                    result["market_cap_fh"] = profile.get("marketCapitalization")
                    result["sources"].append("finnhub_profile")
            except Exception as exc:
                logger.debug(f"[DP] Finnhub fundamentale eroare {symbol}: {exc}")

        return result

    # ── Insider Trading: Finnhub (singurul gratuit) ───────────────────────────

    def get_insider_summary(self, symbol: str) -> dict:
        """
        Rezumat insider trading:
        - sentiment (BULLISH/BEARISH/NEUTRAL)
        - ultimele tranzactii
        - mspr score
        """
        result = {"ticker": symbol, "available": False}
        if not self.finnhub:
            return result

        try:
            sentiment = self.finnhub.get_insider_sentiment(symbol)
            if sentiment:
                result.update(sentiment)
                result["available"] = True

            transactions = self.finnhub.get_insider_transactions(symbol)
            if transactions:
                buys  = [t for t in transactions if "P" in t.get("action", "")]
                sells = [t for t in transactions if "S" in t.get("action", "")]
                result["recent_buys"]  = len(buys)
                result["recent_sells"] = len(sells)
                result["transactions"] = transactions[:5]  # ultimele 5
                result["net_action"]   = "BUY" if len(buys) > len(sells) else \
                                         "SELL" if len(sells) > len(buys) else "NEUTRAL"
        except Exception as exc:
            logger.debug(f"[DP] Insider eroare {symbol}: {exc}")

        return result

    # ── Indicatori Tehnici: Twelve Data → Finnhub /indicator ─────────────────

    def get_indicators(self, symbol: str) -> dict:
        """
        Indicatori tehnici: RSI, MACD, Bollinger Bands, Stochastic, ATR.
        Prioritate: Twelve Data (800/zi) → Finnhub /indicator (60 req/min) → calcul local yfinance
        """
        result = {"ticker": symbol, "available": False}

        # 1. Twelve Data — preferabil (800 req/zi, indicatori precisi)
        if self.twelvedata:
            try:
                td = self.twelvedata.get_all_indicators(symbol)
                if td.get("available"):
                    result.update(td)
                    return result
            except Exception as exc:
                logger.debug(f"[DP] TwelveData indicatori {symbol}: {exc}")

        # 2. Finnhub /indicator fallback (60 req/min — 144x mai rapid decat AV)
        if self.av:
            try:
                rsi = self.av.get_rsi(symbol)
                if rsi is not None:
                    result["rsi"]        = round(rsi, 2)
                    result["rsi_signal"] = "OVERBOUGHT" if rsi > 70 else \
                                           "OVERSOLD"   if rsi < 30 else "NEUTRAL"
                    result["available"]  = True
                macd = self.av.get_macd(symbol)
                if macd:
                    result.update({f"macd_{k}": v for k, v in macd.items()
                                    if k != "source"})
                bb = self.av.get_bbands(symbol)
                if bb:
                    result["bb_upper"]  = round(bb["upper"],  4)
                    result["bb_middle"] = round(bb["middle"], 4)
                    result["bb_lower"]  = round(bb["lower"],  4)
            except Exception as exc:
                logger.debug(f"[DP] Finnhub indicatori eroare {symbol}: {exc}")

        return result

    # ── News Sentiment: Finnhub ──────────────────────────────────────────────

    def get_news_sentiment(self, symbol: str) -> dict:
        """Sentiment agregat din stiri financiare."""
        result = {"ticker": symbol, "available": False}

        if self.finnhub:
            try:
                sent = self.finnhub.get_news_sentiment(symbol)
                if sent:
                    result.update(sent)
                    result["available"] = True
            except Exception as exc:
                logger.debug(f"[DP] Finnhub news eroare {symbol}: {exc}")

        return result

    # ── Earnings Calendar ─────────────────────────────────────────────────────

    def get_earnings(self, symbol: str) -> Optional[dict]:
        """Urmatorul earnings report."""
        if self.finnhub:
            try:
                return self.finnhub.get_earnings_calendar(symbol)
            except Exception:
                pass
        return None

    # ── Full Data — tot intr-un singur apel ───────────────────────────────────

    def get_full_ticker_data(self, symbol: str, yf_func=None) -> dict:
        """
        Aduna toate datele disponibile pentru un ticker.
        Folosit de /api/providers/ticker/<symbol> si de AI analysis.

        Returneaza dict complet cu:
          price, fundamentals, insider, indicators, news, earnings
        """
        import concurrent.futures

        result = {"ticker": symbol, "timestamp": datetime.now().isoformat()}

        # Apeluri paralele — timp total = max(t1,t2,t3,...) nu suma
        with concurrent.futures.ThreadPoolExecutor(max_workers=5) as executor:
            futures = {
                "price":       executor.submit(self.get_price, symbol, yf_func),
                "fundamentals": executor.submit(self.get_fundamentals, symbol),
                "insider":     executor.submit(self.get_insider_summary, symbol),
                "indicators":  executor.submit(self.get_indicators, symbol),
                "news":        executor.submit(self.get_news_sentiment, symbol),
                "earnings":    executor.submit(self.get_earnings, symbol),
            }
            for key, fut in futures.items():
                try:
                    result[key] = fut.result(timeout=15)
                except Exception as exc:
                    logger.debug(f"[DP] {key} eroare {symbol}: {exc}")
                    result[key] = None

        # Score composite simplu pentru UI
        result["composite_score"] = self._compute_score(result)
        return result

    def _compute_score(self, data: dict) -> int:
        """
        Score compozit 0-100 bazat pe datele disponibile.
        Folosit pentru sorting in UI.
        """
        score = 50  # neutru

        # Insider sentiment
        ins = data.get("insider") or {}
        mspr = ins.get("mspr", 0) or 0
        if mspr > 0.3:   score += 15
        elif mspr > 0:   score += 7
        elif mspr < -0.3: score -= 15
        elif mspr < 0:   score -= 7

        # RSI
        ind = data.get("indicators") or {}
        rsi = ind.get("rsi")
        if rsi:
            if rsi < 30:   score += 10   # oversold → potential bounce
            elif rsi > 70: score -= 10   # overbought → potential short

        # News sentiment
        ns = data.get("news") or {}
        bull = ns.get("bullish_pct", 0) or 0
        bear = ns.get("bearish_pct", 0) or 0
        if bull > 60:  score += 8
        elif bear > 60: score -= 8

        # MACD
        macd_bull = ind.get("macd_bullish")
        if macd_bull is True:  score += 5
        elif macd_bull is False: score -= 5

        # Analyst ratings
        fund = data.get("fundamentals") or {}
        buy_r  = fund.get("analyst_buy", 0) or 0
        sell_r = fund.get("analyst_sell", 0) or 0
        if buy_r > sell_r * 2:  score += 7
        elif sell_r > buy_r * 2: score -= 7

        return max(0, min(100, score))


# ─────────────────────────────────────────────────────────────────────────────
#  Singleton global
# ─────────────────────────────────────────────────────────────────────────────
_manager_instance: Optional[DataProviderManager] = None
_manager_lock = threading.Lock()

def get_provider_manager(config: dict = None) -> Optional[DataProviderManager]:
    """
    Returneaza instanta globala DataProviderManager.
    Prima apelare cu config o initializeaza.
    Apelari ulterioare fara config returneaza instanta existenta.
    """
    global _manager_instance
    with _manager_lock:
        if _manager_instance is None and config is not None:
            _manager_instance = DataProviderManager(config)
        return _manager_instance

def reinit_provider_manager(config: dict) -> DataProviderManager:
    """Reinitializeaza managerul (la schimbarea cheilor API)."""
    global _manager_instance
    with _manager_lock:
        _manager_instance = DataProviderManager(config)
        return _manager_instance
