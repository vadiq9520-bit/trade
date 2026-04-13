#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
AGENT_LLM.PY — Agent 1: Analiză Fundamentală + Sentiment (stil TradingAgents)
==============================================================================
Implementează 4 analiști specializați care rulează în paralel:
  - Analyst_Fundamental : P/E, EPS, creștere venituri, bilanț, sectorul pieței
  - Analyst_Technical   : RSI, MACD, Bollinger Bands, trend, suport/rezistență
  - Analyst_Sentiment   : știri recente, social media, fear/greed index
  - Analyst_News        : catalizatori de știri, earnings, FDA, SEC filings

Fiecare analist produce un raport structurat (Pydantic).
Managerul de dezbatere organizează Bull vs Bear pe baza rapoartelor.
Output final: LLMSignal cu direcție + confidence + rezumat dezbatere.
"""

from __future__ import annotations

import json
import logging
import os
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta
from typing import List, Optional

logger = logging.getLogger("agent_llm")

# ─────────────────────────────────────────────────────────────────────────────
#  MODELE PYDANTIC (output structurat)
# ─────────────────────────────────────────────────────────────────────────────

try:
    from pydantic import BaseModel, Field
    _PYDANTIC_OK = True
except ImportError:
    # Fallback simplu dacă pydantic nu e instalat
    class BaseModel:
        def __init__(self, **kwargs):
            for k, v in kwargs.items():
                setattr(self, k, v)
        def model_dump(self):
            return self.__dict__
    def Field(default=None, **kwargs):
        return default
    _PYDANTIC_OK = False


class AnalystReport(BaseModel):
    """Raportul unui analist individual."""
    analyst_type: str = Field(default="unknown")
    direction: str    = Field(default="NEUTRAL")   # BULLISH / BEARISH / NEUTRAL
    confidence: float = Field(default=50.0)         # 0-100
    summary: str      = Field(default="")
    key_points: List[str] = Field(default_factory=list)
    risk_factors: List[str] = Field(default_factory=list)
    ai_used: str      = Field(default="")
    error: str        = Field(default="")


class DebateResult(BaseModel):
    """Rezultatul dezbaterii Bull vs Bear."""
    bull_score: float = Field(default=50.0)
    bear_score: float = Field(default=50.0)
    winner: str       = Field(default="NEUTRAL")   # BULL / BEAR / NEUTRAL
    consensus_direction: str = Field(default="NEUTRAL")  # LONG / SHORT / NEUTRAL
    consensus_confidence: float = Field(default=50.0)
    debate_summary: str = Field(default="")
    analyst_agreement: int = Field(default=0)  # câți analiști sunt de acord


class LLMSignal(BaseModel):
    """Semnalul final produs de Agent 1."""
    symbol: str       = Field(default="")
    direction: str    = Field(default="NEUTRAL")   # LONG / SHORT / NEUTRAL
    confidence: float = Field(default=50.0)
    entry_price: float = Field(default=0.0)
    stop_loss: float  = Field(default=0.0)
    take_profit: float = Field(default=0.0)
    debate: Optional[DebateResult] = None
    reports: List[AnalystReport] = Field(default_factory=list)
    timestamp: str    = Field(default_factory=lambda: datetime.now().isoformat())
    analysis_time_sec: float = Field(default=0.0)

    def to_dict(self) -> dict:
        """Conversie la dict pentru transmitere JSON."""
        d = {
            "symbol": self.symbol,
            "direction": self.direction,
            "confidence": self.confidence,
            "entry_price": self.entry_price,
            "stop_loss": self.stop_loss,
            "take_profit": self.take_profit,
            "timestamp": self.timestamp,
            "analysis_time_sec": self.analysis_time_sec,
        }
        if self.debate:
            d["debate"] = self.debate.model_dump() if _PYDANTIC_OK else vars(self.debate)
        d["reports"] = [
            (r.model_dump() if _PYDANTIC_OK else vars(r)) for r in self.reports
        ]
        return d


# ─────────────────────────────────────────────────────────────────────────────
#  PROMPTURI PER ANALIST
# ─────────────────────────────────────────────────────────────────────────────

_FUNDAMENTAL_PROMPT = """Ești un analist fundamental senior la un fond de investiții.
Analizează ticker-ul {symbol} pe baza datelor de mai jos.

DATE DISPONIBILE:
{data}

Evaluează:
- Valoarea fundamentală vs prețul curent
- Momentum câștiguri (EPS trend, revenue growth)
- Poziția în sector și față de competitori
- Semnale de supraevaluare sau subevaluare

Răspunde STRICT cu JSON (fără markdown):
{{
  "direction": "BULLISH|BEARISH|NEUTRAL",
  "confidence": <50-95>,
  "summary": "Rezumat 2-3 propoziții",
  "key_points": ["punct1", "punct2", "punct3"],
  "risk_factors": ["risc1", "risc2"],
  "fair_value_estimate": <preț float sau null>
}}"""

_TECHNICAL_PROMPT = """Ești un analist tehnic expert în pattern recognition și price action.
Analizează ticker-ul {symbol} pe baza indicatorilor tehnici de mai jos.

DATE TEHNICE:
{data}

Evaluează:
- Trendul principal (4H, 1D)
- Nivele cheie de suport și rezistență
- Semnale RSI, MACD, Bollinger Bands
- Pattern-uri candlestick sau chart pattern-uri
- Volum vs price action

Răspunde STRICT cu JSON (fără markdown):
{{
  "direction": "BULLISH|BEARISH|NEUTRAL",
  "confidence": <50-95>,
  "summary": "Rezumat tehnic 2-3 propoziții",
  "key_points": ["suport la X", "rezistență la Y", "RSI..."],
  "risk_factors": ["fals breakout posibil", "volum slab"],
  "key_levels": {{"support": <float>, "resistance": <float>}}
}}"""

_SENTIMENT_PROMPT = """Ești un analist specializat în sentiment de piață și comportamentul investitorilor.
Analizează sentimentul actual pentru ticker-ul {symbol}.

DATE DE SENTIMENT:
{data}

Evaluează:
- Sentimentul general al pieței (Fear & Greed)
- Poziționarea retail vs instituțional
- Short interest și squeeze potential
- Sentimentul față de sectorul din care face parte

Răspunde STRICT cu JSON (fără markdown):
{{
  "direction": "BULLISH|BEARISH|NEUTRAL",
  "confidence": <50-95>,
  "summary": "Rezumat sentiment 2-3 propoziții",
  "key_points": ["sentiment pozitiv pe social media", "short interest ridicat"],
  "risk_factors": ["overcrowded trade", "market fear ridicat"],
  "sentiment_score": <-100 la +100>
}}"""

_NEWS_PROMPT = """Ești un analist specializat în catalizatori fundamentali și știri de piață.
Analizează știrile și evenimentele recente pentru ticker-ul {symbol}.

DATE ȘI CONTEXT:
{data}

Evaluează:
- Catalizatori recenți (earnings, FDA, SEC, M&A, insider trading)
- Știri pozitive vs negative din ultimele 7 zile
- Potențiale catalizatori viitori (calendarul evenimentelor)
- Impact macro (Fed, rate, inflație) asupra ticker-ului

Răspunde STRICT cu JSON (fără markdown):
{{
  "direction": "BULLISH|BEARISH|NEUTRAL",
  "confidence": <50-95>,
  "summary": "Rezumat catalizatori 2-3 propoziții",
  "key_points": ["earnings beat cu 15%", "FDA approval așteptat Q2"],
  "risk_factors": ["investigație SEC posibilă", "concurență crescută"],
  "next_catalyst": "descriere catalyst următor sau null"
}}"""

_DEBATE_PROMPT = """Ești un moderator de dezbatere la un fond hedge.
Ai primit rapoartele a 4 analiști pentru ticker-ul {symbol}.
Organizează o dezbatere Bull vs Bear și trage concluzia finală.

RAPOARTE ANALIȘTI:
{reports}

PREȚUL CURENT: ${current_price}

Organizează argumentele:
- BULL (pozitiv): colectează toate argumentele bullish
- BEAR (negativ): colectează toate argumentele bearish

Răspunde STRICT cu JSON (fără markdown):
{{
  "bull_score": <0-100 puterea argumentelor bullish>,
  "bear_score": <0-100 puterea argumentelor bearish>,
  "winner": "BULL|BEAR|NEUTRAL",
  "consensus_direction": "LONG|SHORT|NEUTRAL",
  "consensus_confidence": <50-95>,
  "debate_summary": "Rezumat dezbatere 3-4 propoziții cu decizia finală",
  "entry_suggestion": <float preț intrare sau null>,
  "stop_loss_suggestion": <float sau null>,
  "take_profit_suggestion": <float sau null>
}}"""


# ─────────────────────────────────────────────────────────────────────────────
#  APELURI API
# ─────────────────────────────────────────────────────────────────────────────

def _call_openai(prompt: str, system: str = "", model: str = "gpt-4o-mini") -> str:
    """Apelează OpenAI API și returnează textul răspunsului."""
    api_key = os.getenv("OPENAI_API_KEY", "")
    if not api_key:
        raise RuntimeError("OPENAI_API_KEY lipsă")
    try:
        import openai
        client = openai.OpenAI(api_key=api_key)
        messages = []
        if system:
            messages.append({"role": "system", "content": system})
        messages.append({"role": "user", "content": prompt})
        resp = client.chat.completions.create(
            model=model,
            messages=messages,
            max_tokens=800,
            temperature=0.3,
        )
        return resp.choices[0].message.content.strip()
    except ImportError:
        raise RuntimeError("openai library nu e instalată")


def _call_anthropic(prompt: str, system: str = "") -> str:
    """Apelează Anthropic Claude API."""
    api_key = os.getenv("ANTHROPIC_API_KEY", "")
    if not api_key:
        raise RuntimeError("ANTHROPIC_API_KEY lipsă")
    try:
        import anthropic
        client = anthropic.Anthropic(api_key=api_key)
        resp = client.messages.create(
            model="claude-haiku-4-5-20251001",
            max_tokens=800,
            system=system or "You are a financial analysis expert. Respond only with valid JSON.",
            messages=[{"role": "user", "content": prompt}],
        )
        return resp.content[0].text.strip()
    except ImportError:
        raise RuntimeError("anthropic library nu e instalată")


def _call_deepseek(prompt: str, system: str = "") -> str:
    """Apelează DeepSeek API (compatibil OpenAI)."""
    api_key = os.getenv("DEEPSEEK_API_KEY", "")
    if not api_key:
        raise RuntimeError("DEEPSEEK_API_KEY lipsă")
    try:
        import openai
        client = openai.OpenAI(api_key=api_key, base_url="https://api.deepseek.com")
        messages = []
        if system:
            messages.append({"role": "system", "content": system})
        messages.append({"role": "user", "content": prompt})
        resp = client.chat.completions.create(
            model="deepseek-chat",
            messages=messages,
            max_tokens=800,
            temperature=0.3,
        )
        return resp.choices[0].message.content.strip()
    except ImportError:
        raise RuntimeError("openai library nu e instalată")


def _best_available_llm(prompt: str, system: str = "") -> str:
    """Încearcă API-urile în ordine de disponibilitate."""
    for fn in [_call_openai, _call_anthropic, _call_deepseek]:
        try:
            return fn(prompt, system)
        except Exception:
            continue
    raise RuntimeError("Niciun API LLM disponibil")


def _parse_json_response(text: str) -> dict:
    """Parsează răspunsul JSON, eliminating markdown blocks dacă există."""
    text = text.strip()
    # Elimină ```json ... ```
    if text.startswith("```"):
        lines = text.split("\n")
        text = "\n".join(lines[1:-1] if lines[-1].strip() == "```" else lines[1:])
    return json.loads(text)


# ─────────────────────────────────────────────────────────────────────────────
#  FUNCȚII DE DATE
# ─────────────────────────────────────────────────────────────────────────────

def _fetch_market_data(symbol: str) -> dict:
    """
    Preia date de piață pentru construirea prompturilor.
    Folosește yfinance pentru date OHLCV + indicatori tehnici.
    """
    data = {
        "symbol": symbol,
        "price": 0.0,
        "change_pct": 0.0,
        "volume": 0,
        "avg_volume": 0,
        "market_cap": 0,
        "pe_ratio": None,
        "eps": None,
        "revenue_growth": None,
        "rsi_14": 50.0,
        "macd": 0.0,
        "macd_signal": 0.0,
        "bb_upper": 0.0,
        "bb_lower": 0.0,
        "atr_14": 0.0,
        "sma_20": 0.0,
        "sma_50": 0.0,
        "sma_200": 0.0,
        "52w_high": 0.0,
        "52w_low": 0.0,
    }
    try:
        import yfinance as yf
        import numpy as np

        tk = yf.Ticker(symbol)
        info = tk.info or {}

        # Date de bază
        data["price"]         = float(info.get("currentPrice") or info.get("regularMarketPrice") or 0)
        data["change_pct"]    = float(info.get("regularMarketChangePercent") or 0)
        data["volume"]        = int(info.get("volume") or 0)
        data["avg_volume"]    = int(info.get("averageVolume") or 0)
        data["market_cap"]    = float(info.get("marketCap") or 0)
        data["pe_ratio"]      = info.get("trailingPE")
        data["eps"]           = info.get("trailingEps")
        data["revenue_growth"]= info.get("revenueGrowth")
        data["52w_high"]      = float(info.get("fiftyTwoWeekHigh") or 0)
        data["52w_low"]       = float(info.get("fiftyTwoWeekLow") or 0)

        # Date istorice pentru indicatori tehnici
        hist = tk.history(period="60d", interval="1d", auto_adjust=True)
        if hist is not None and len(hist) >= 20:
            closes = hist["Close"].values.flatten()
            volumes = hist["Volume"].values.flatten()

            # RSI-14
            deltas = np.diff(closes)
            gains  = np.where(deltas > 0, deltas, 0)
            losses = np.where(deltas < 0, -deltas, 0)
            avg_g  = np.mean(gains[-14:]) if len(gains) >= 14 else 1
            avg_l  = np.mean(losses[-14:]) if len(losses) >= 14 else 1
            rs     = avg_g / avg_l if avg_l > 0 else 100
            data["rsi_14"] = round(100 - (100 / (1 + rs)), 2)

            # SMA-uri
            data["sma_20"]  = round(float(np.mean(closes[-20:])), 4) if len(closes) >= 20 else 0
            data["sma_50"]  = round(float(np.mean(closes[-50:])), 4) if len(closes) >= 50 else 0
            data["sma_200"] = round(float(np.mean(closes[-200:])), 4) if len(closes) >= 200 else 0

            # MACD (12, 26, 9)
            if len(closes) >= 26:
                ema12 = float(closes[-12:].mean())
                ema26 = float(closes[-26:].mean())
                data["macd"] = round(ema12 - ema26, 4)

            # ATR-14
            if len(hist) >= 15:
                highs  = hist["High"].values[-15:]
                lows   = hist["Low"].values[-15:]
                tr_arr = [max(highs[i] - lows[i],
                              abs(highs[i] - closes[i-2]),
                              abs(lows[i]  - closes[i-2]))
                          for i in range(1, 15)]
                data["atr_14"] = round(float(np.mean(tr_arr)), 4)

            # Bollinger Bands (20, 2)
            if len(closes) >= 20:
                sma20 = float(np.mean(closes[-20:]))
                std20 = float(np.std(closes[-20:]))
                data["bb_upper"] = round(sma20 + 2 * std20, 4)
                data["bb_lower"] = round(sma20 - 2 * std20, 4)

    except Exception as e:
        logger.debug(f"[AgentLLM] _fetch_market_data {symbol}: {e}")

    return data


def _format_data_for_analyst(data: dict, analyst_type: str) -> str:
    """Formatează datele de piață pentru promptul unui analist specific."""
    p    = data.get("price", 0)
    chg  = data.get("change_pct", 0)
    vol  = data.get("volume", 0)
    avol = data.get("avg_volume", 0)
    mc   = data.get("market_cap", 0)

    if analyst_type == "fundamental":
        return (
            f"Preț curent: ${p:.2f} ({chg:+.2f}%)\n"
            f"Market Cap: ${mc/1e9:.2f}B\n"
            f"P/E Ratio: {data.get('pe_ratio', 'N/A')}\n"
            f"EPS (TTM): {data.get('eps', 'N/A')}\n"
            f"Revenue Growth: {data.get('revenue_growth', 'N/A')}\n"
            f"52W High: ${data.get('52w_high', 0):.2f} | 52W Low: ${data.get('52w_low', 0):.2f}\n"
            f"Volum: {vol:,} (avg: {avol:,})\n"
        )
    elif analyst_type == "technical":
        price = data.get("price", 0)
        return (
            f"Preț: ${price:.2f}\n"
            f"RSI(14): {data.get('rsi_14', 50):.1f}\n"
            f"MACD: {data.get('macd', 0):.4f}\n"
            f"SMA20: ${data.get('sma_20', 0):.2f} | SMA50: ${data.get('sma_50', 0):.2f} | SMA200: ${data.get('sma_200', 0):.2f}\n"
            f"BB Upper: ${data.get('bb_upper', 0):.2f} | BB Lower: ${data.get('bb_lower', 0):.2f}\n"
            f"ATR(14): ${data.get('atr_14', 0):.4f}\n"
            f"52W High: ${data.get('52w_high', 0):.2f} | 52W Low: ${data.get('52w_low', 0):.2f}\n"
            f"Volum vs medie: {(vol/avol*100 if avol else 0):.0f}%\n"
        )
    elif analyst_type == "sentiment":
        rsi   = data.get("rsi_14", 50)
        vr    = (vol / avol * 100 if avol else 100)
        dist_52h = ((data.get('52w_high', p) - p) / p * 100) if p > 0 else 0
        return (
            f"Preț: ${data.get('price', 0):.2f} ({chg:+.2f}%)\n"
            f"RSI(14): {rsi:.1f} — {'Supracumpărat' if rsi > 70 else 'Supravândut' if rsi < 30 else 'Neutru'}\n"
            f"Volum relativ: {vr:.0f}% din medie\n"
            f"Distanță față de 52W High: {dist_52h:.1f}%\n"
            f"Market Cap: ${mc/1e9:.2f}B\n"
        )
    else:  # news
        return (
            f"Simbol: {data.get('symbol', '')}\n"
            f"Preț: ${data.get('price', 0):.2f} ({data.get('change_pct', 0):+.2f}%)\n"
            f"52W Range: ${data.get('52w_low', 0):.2f} - ${data.get('52w_high', 0):.2f}\n"
            f"Market Cap: ${mc/1e9:.2f}B\n"
            f"Volum: {vol:,} (medie: {avol:,})\n"
        )


# ─────────────────────────────────────────────────────────────────────────────
#  ANALIȘTI INDIVIDUALI
# ─────────────────────────────────────────────────────────────────────────────

def _run_analyst(analyst_type: str, symbol: str, data: dict) -> AnalystReport:
    """
    Rulează un analist specific și returnează raportul său.
    analyst_type: 'fundamental' | 'technical' | 'sentiment' | 'news'
    """
    prompts = {
        "fundamental": _FUNDAMENTAL_PROMPT,
        "technical":   _TECHNICAL_PROMPT,
        "sentiment":   _SENTIMENT_PROMPT,
        "news":        _NEWS_PROMPT,
    }
    template = prompts.get(analyst_type, _TECHNICAL_PROMPT)
    formatted_data = _format_data_for_analyst(data, analyst_type)
    prompt = template.format(symbol=symbol, data=formatted_data)

    # Determină ce AI să folosim (rotație pentru load balancing)
    ai_order = {
        "fundamental": [_call_openai, _call_anthropic, _call_deepseek],
        "technical":   [_call_anthropic, _call_deepseek, _call_openai],
        "sentiment":   [_call_deepseek, _call_openai, _call_anthropic],
        "news":        [_call_openai, _call_deepseek, _call_anthropic],
    }
    ai_names = {
        _call_openai:    "openai",
        _call_anthropic: "anthropic",
        _call_deepseek:  "deepseek",
    }

    last_err = ""
    for fn in ai_order.get(analyst_type, [_call_openai]):
        try:
            raw = fn(prompt)
            parsed = _parse_json_response(raw)
            direction = str(parsed.get("direction", "NEUTRAL")).upper()
            # Normalizare direcție
            if direction in ("BULLISH", "LONG", "BUY"):
                direction = "BULLISH"
            elif direction in ("BEARISH", "SHORT", "SELL"):
                direction = "BEARISH"
            else:
                direction = "NEUTRAL"
            return AnalystReport(
                analyst_type = analyst_type,
                direction    = direction,
                confidence   = float(parsed.get("confidence", 50)),
                summary      = str(parsed.get("summary", ""))[:400],
                key_points   = list(parsed.get("key_points", []))[:5],
                risk_factors = list(parsed.get("risk_factors", []))[:3],
                ai_used      = ai_names.get(fn, "unknown"),
            )
        except Exception as e:
            last_err = str(e)
            logger.debug(f"[AgentLLM] analyst={analyst_type} fn={fn.__name__} err={e}")
            continue

    # Fallback heuristic dacă toate API-urile eșuează
    rsi = data.get("rsi_14", 50)
    chg = data.get("change_pct", 0)
    direction = "BEARISH" if (rsi > 70 or chg > 3) else "BULLISH" if (rsi < 30 or chg < -3) else "NEUTRAL"
    return AnalystReport(
        analyst_type = analyst_type,
        direction    = direction,
        confidence   = 55.0,
        summary      = f"Analiză heuristică (API indisponibil): RSI={rsi:.1f}, change={chg:.2f}%",
        key_points   = [f"RSI: {rsi:.1f}", f"Variație: {chg:.2f}%"],
        risk_factors = ["API LLM indisponibil"],
        ai_used      = "heuristic",
        error        = last_err[:200],
    )


# ─────────────────────────────────────────────────────────────────────────────
#  DEZBATERE BULL vs BEAR
# ─────────────────────────────────────────────────────────────────────────────

def _run_debate(symbol: str, reports: list, current_price: float) -> DebateResult:
    """
    Organizează dezbaterea Bull vs Bear pe baza rapoartelor celor 4 analiști.
    Dacă API-ul LLM nu e disponibil, dezbaterea se face prin vot simplu.
    """
    # Vot simplu ca fallback
    bull_count = sum(1 for r in reports if r.direction == "BULLISH")
    bear_count = sum(1 for r in reports if r.direction == "BEARISH")
    conf_avg   = sum(r.confidence for r in reports) / max(len(reports), 1)

    if bull_count > bear_count:
        simple_winner = "BULL"
        simple_dir    = "LONG"
    elif bear_count > bull_count:
        simple_winner = "BEAR"
        simple_dir    = "SHORT"
    else:
        simple_winner = "NEUTRAL"
        simple_dir    = "NEUTRAL"

    # Încearcă dezbaterea reală cu LLM
    try:
        reports_text = "\n\n".join([
            f"[{r.analyst_type.upper()}] Direcție: {r.direction} (conf: {r.confidence:.0f}%)\n"
            f"Rezumat: {r.summary}\n"
            f"Argumente cheie: {'; '.join(r.key_points[:3])}"
            for r in reports
        ])
        prompt = _DEBATE_PROMPT.format(
            symbol=symbol,
            reports=reports_text,
            current_price=current_price
        )
        raw    = _best_available_llm(prompt)
        parsed = _parse_json_response(raw)

        winner = str(parsed.get("winner", simple_winner)).upper()
        if winner not in ("BULL", "BEAR", "NEUTRAL"):
            winner = simple_winner

        cons_dir = str(parsed.get("consensus_direction", simple_dir)).upper()
        if cons_dir not in ("LONG", "SHORT", "NEUTRAL"):
            cons_dir = simple_dir

        return DebateResult(
            bull_score           = float(parsed.get("bull_score", bull_count / max(len(reports), 1) * 100)),
            bear_score           = float(parsed.get("bear_score", bear_count / max(len(reports), 1) * 100)),
            winner               = winner,
            consensus_direction  = cons_dir,
            consensus_confidence = float(parsed.get("consensus_confidence", conf_avg)),
            debate_summary       = str(parsed.get("debate_summary", ""))[:600],
            analyst_agreement    = max(bull_count, bear_count),
        )
    except Exception as e:
        logger.debug(f"[AgentLLM] debate failed, folosesc vot simplu: {e}")
        return DebateResult(
            bull_score           = bull_count / max(len(reports), 1) * 100,
            bear_score           = bear_count / max(len(reports), 1) * 100,
            winner               = simple_winner,
            consensus_direction  = simple_dir,
            consensus_confidence = conf_avg,
            debate_summary       = (
                f"Vot analiști: {bull_count} BULLISH, {bear_count} BEARISH, "
                f"{len(reports)-bull_count-bear_count} NEUTRAL. "
                f"Concluzie: {simple_dir} (conf: {conf_avg:.0f}%)"
            ),
            analyst_agreement    = max(bull_count, bear_count),
        )


# ─────────────────────────────────────────────────────────────────────────────
#  AGENT LLM — INTERFAȚĂ PRINCIPALĂ
# ─────────────────────────────────────────────────────────────────────────────

class AgentLLM:
    """
    Agent 1: Analiză fundamentală + sentiment bazat pe LLM.

    Utilizare:
        agent = AgentLLM()
        signal = agent.analyze("AAPL")
        print(signal.direction, signal.confidence)
    """

    def __init__(self):
        self._cache: dict = {}   # cache rezultate {symbol: (timestamp, signal)}
        self._cache_ttl = 300    # 5 minute cache

    def analyze(self, symbol: str, force_refresh: bool = False) -> LLMSignal:
        """
        Rulează toți 4 analiști în paralel + dezbaterea Bull vs Bear.
        Returnează LLMSignal cu decizia finală.
        """
        sym = symbol.upper().strip()
        t0  = time.time()

        # Verifică cache
        if not force_refresh and sym in self._cache:
            ts, cached = self._cache[sym]
            if time.time() - ts < self._cache_ttl:
                logger.debug(f"[AgentLLM] cache hit: {sym}")
                return cached

        logger.info(f"[AgentLLM] Analizez {sym} cu 4 analiști în paralel...")

        # Preia datele de piață o singură dată
        data = _fetch_market_data(sym)
        current_price = float(data.get("price", 0))

        if current_price <= 0:
            # Simbol invalid sau date indisponibile
            return LLMSignal(
                symbol=sym, direction="NEUTRAL", confidence=0.0,
                analysis_time_sec=time.time() - t0,
            )

        # Rulează cei 4 analiști în paralel
        analyst_types = ["fundamental", "technical", "sentiment", "news"]
        reports: list = []

        with ThreadPoolExecutor(max_workers=4, thread_name_prefix="Analyst") as ex:
            futures = {
                ex.submit(_run_analyst, atype, sym, data): atype
                for atype in analyst_types
            }
            for fut in as_completed(futures, timeout=45):
                try:
                    reports.append(fut.result(timeout=45))
                except Exception as e:
                    atype = futures[fut]
                    logger.warning(f"[AgentLLM] analyst={atype} timeout/err: {e}")
                    reports.append(AnalystReport(
                        analyst_type=atype, direction="NEUTRAL",
                        confidence=50.0, summary="Timeout", error=str(e)
                    ))

        # Dezbatere Bull vs Bear
        debate = _run_debate(sym, reports, current_price)

        # Calculează SL și TP din ATR
        atr     = float(data.get("atr_14", current_price * 0.02))
        if debate.consensus_direction == "LONG":
            sl = round(current_price - atr * 1.5, 4)
            tp = round(current_price + atr * 3.0, 4)
        elif debate.consensus_direction == "SHORT":
            sl = round(current_price + atr * 1.5, 4)
            tp = round(current_price - atr * 3.0, 4)
        else:
            sl = tp = 0.0

        signal = LLMSignal(
            symbol              = sym,
            direction           = debate.consensus_direction,
            confidence          = debate.consensus_confidence,
            entry_price         = current_price,
            stop_loss           = sl,
            take_profit         = tp,
            debate              = debate,
            reports             = reports,
            analysis_time_sec   = round(time.time() - t0, 2),
        )

        # Salvează în cache
        self._cache[sym] = (time.time(), signal)
        logger.info(
            f"[AgentLLM] {sym}: {signal.direction} conf={signal.confidence:.0f}% "
            f"în {signal.analysis_time_sec:.1f}s"
        )
        return signal


# Instanță singleton
_agent_llm_instance: Optional[AgentLLM] = None

def get_agent_llm() -> AgentLLM:
    """Returnează instanța singleton AgentLLM."""
    global _agent_llm_instance
    if _agent_llm_instance is None:
        _agent_llm_instance = AgentLLM()
    return _agent_llm_instance
