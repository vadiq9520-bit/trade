#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
AGENT_RISK_MANAGER.PY — Agent 3: Risk Management + VAE + Decizie Finală (stil FineFT)
========================================================================================
Implementează:

  1. VAE (Variational Autoencoder) pentru detectarea regimului pieței:
     - Antrenat pe date istorice normale
     - Reconstruction error ridicat → regim UNKNOWN → mod conservator
     - Reconstruction error normal → regim KNOWN → execuție normală

  2. Ensemble Q-learners cu update selectiv:
     - Actualizează doar modelele care performează bine pe regimul curent
     - Evită overfitting pe regimuri trecute

  3. Conservative policy routing:
     - Regim KNOWN: execută cu position sizing normal
     - Regim UNKNOWN: reduce position sizing cu 50%, crește threshold confidence

  4. Decizie finală:
     - Combină semnalele de la Agent1 (LLM) și Agent2 (RL)
     - Aplică filtrele de risc (daily loss limit, max positions, regime)
     - Returnează HybridDecision cu action + position_size + confidence
"""

from __future__ import annotations

import json
import logging
import os
import pickle
import threading
import time
from datetime import datetime, date
from typing import Dict, Optional, Tuple

import numpy as np

logger = logging.getLogger("agent_risk_manager")

BASE_DIR   = os.path.dirname(os.path.abspath(__file__))
MODELS_DIR = os.path.join(BASE_DIR, "data", "rl_models")
os.makedirs(MODELS_DIR, exist_ok=True)

# ─────────────────────────────────────────────────────────────────────────────
#  PARAMETRI DE RISC (modificabili din config)
# ─────────────────────────────────────────────────────────────────────────────

DEFAULT_RISK_CONFIG = {
    "max_risk_per_trade":  0.005,   # 0.5% din equity per trade
    "max_daily_loss":      0.02,    # 2% pierdere maximă zilnică
    "rr_ratio":            2.0,     # Risk:Reward = 1:2
    "min_confidence":      65.0,    # Confidence minimă pentru execuție
    "min_confidence_unknown": 80.0, # Confidence minimă în regim UNKNOWN
    "position_size_reduction": 0.5, # Reducere sizing în regim UNKNOWN (50%)
    "vae_threshold": 0.05,          # Reconstruction error > threshold → UNKNOWN
    "max_open_positions": 5,        # Max poziții simultane
}

# ─────────────────────────────────────────────────────────────────────────────
#  MODELE DE OUTPUT
# ─────────────────────────────────────────────────────────────────────────────

class HybridDecision:
    """Decizia finală a sistemului hybrid, produsă de Agent 3."""

    def __init__(self):
        self.symbol: str          = ""
        self.action: str          = "PASS"   # BUY / SELL_SHORT / PASS
        self.direction: str       = "NEUTRAL"
        self.confidence: float    = 50.0
        self.position_size: int   = 0        # număr de acțiuni
        self.entry_price: float   = 0.0
        self.stop_loss: float     = 0.0
        self.take_profit: float   = 0.0
        self.regime: str          = "KNOWN"  # KNOWN / UNKNOWN
        self.regime_score: float  = 0.0      # reconstruction error VAE
        self.conservative_mode: bool = False
        self.blocking_reason: str = ""       # motiv dacă PASS
        self.signal_llm_dir: str  = "NEUTRAL"
        self.signal_rl_dir: str   = "NEUTRAL"
        self.llm_confidence: float = 50.0
        self.rl_confidence: float  = 50.0
        self.final_score: float   = 50.0     # scor compus 0-100
        self.timestamp: str       = datetime.now().isoformat()

    def to_dict(self) -> dict:
        return self.__dict__.copy()

    def to_telegram_message(self) -> str:
        """Formatează decizia pentru mesaj Telegram."""
        icon = "🟢" if self.action == "BUY" else "🔴" if self.action == "SELL_SHORT" else "⚪"
        regime_icon = "🌐" if self.regime == "KNOWN" else "⚠️"
        mode_str = " [MOD CONSERVATOR]" if self.conservative_mode else ""

        if self.action == "PASS":
            return (
                f"⚪ <b>HYBRID ANALYSIS — {self.symbol}</b>\n"
                f"━━━━━━━━━━━━━━━━━\n"
                f"🚫 <b>PASS</b> — {self.blocking_reason}\n\n"
                f"{regime_icon} Regim: <b>{self.regime}</b> (score: {self.regime_score:.4f})\n"
                f"📊 Scor final: <b>{self.final_score:.1f}%</b>\n"
                f"Agent1 (LLM): {self.signal_llm_dir} ({self.llm_confidence:.0f}%)\n"
                f"Agent2 (RL):  {self.signal_rl_dir} ({self.rl_confidence:.0f}%)"
            )

        dir_str = "📈 LONG" if self.direction == "LONG" else "📉 SHORT"
        return (
            f"{icon} <b>HYBRID SIGNAL — {self.symbol}</b>{mode_str}\n"
            f"━━━━━━━━━━━━━━━━━\n"
            f"{dir_str} | Conf: <b>{self.confidence:.1f}%</b>\n\n"
            f"💰 Entry:  <code>${self.entry_price:.4f}</code>\n"
            f"🛑 SL:     <code>${self.stop_loss:.4f}</code>\n"
            f"🎯 TP:     <code>${self.take_profit:.4f}</code>\n"
            f"📦 Qty:    <code>{self.position_size}</code> acțiuni\n\n"
            f"{regime_icon} Regim: <b>{self.regime}</b>\n"
            f"📊 Scor final: <b>{self.final_score:.1f}%</b>\n"
            f"Agent1 LLM: {self.signal_llm_dir} ({self.llm_confidence:.0f}%)\n"
            f"Agent2 RL:  {self.signal_rl_dir} ({self.rl_confidence:.0f}%)"
        )


# ─────────────────────────────────────────────────────────────────────────────
#  VAE — VARIATIONAL AUTOENCODER (PyTorch)
# ─────────────────────────────────────────────────────────────────────────────

class MarketVAE:
    """
    VAE pentru detectarea regimului de piață.
    Antrenat pe date normale → reconstruction error mic.
    Date anormale (regim necunoscut) → reconstruction error mare.
    """

    def __init__(self, input_dim: int = 18, latent_dim: int = 8, beta: float = 1.0):
        self.input_dim  = input_dim
        self.latent_dim = latent_dim
        self.beta       = beta
        self.model      = None
        self.threshold  = 0.05   # reconstruction error threshold
        self._trained   = False
        self._scaler    = None

    def _build_model(self):
        """Construiește modelul VAE în PyTorch."""
        try:
            import torch
            import torch.nn as nn

            class VAEModel(nn.Module):
                def __init__(self, in_dim, lat_dim):
                    super().__init__()
                    # Encoder
                    self.enc_fc1 = nn.Linear(in_dim, 32)
                    self.enc_fc2 = nn.Linear(32, 16)
                    self.mu_fc   = nn.Linear(16, lat_dim)
                    self.logv_fc = nn.Linear(16, lat_dim)
                    # Decoder
                    self.dec_fc1 = nn.Linear(lat_dim, 16)
                    self.dec_fc2 = nn.Linear(16, 32)
                    self.dec_out = nn.Linear(32, in_dim)
                    self.relu    = nn.ReLU()
                    self.sigmoid = nn.Sigmoid()

                def encode(self, x):
                    h = self.relu(self.enc_fc1(x))
                    h = self.relu(self.enc_fc2(h))
                    return self.mu_fc(h), self.logv_fc(h)

                def reparameterize(self, mu, logvar):
                    std = (logvar * 0.5).exp()
                    eps = torch.randn_like(std)
                    return mu + eps * std

                def decode(self, z):
                    h = self.relu(self.dec_fc1(z))
                    h = self.relu(self.dec_fc2(h))
                    return self.dec_out(h)

                def forward(self, x):
                    mu, logvar = self.encode(x)
                    z = self.reparameterize(mu, logvar)
                    return self.decode(z), mu, logvar

            return VAEModel(self.input_dim, self.latent_dim)
        except ImportError:
            return None

    def train(self, X: np.ndarray, epochs: int = 100) -> None:
        """Antrenează VAE pe datele de antrenament."""
        try:
            import torch
            import torch.nn as nn
            import torch.optim as optim

            model = self._build_model()
            if model is None:
                logger.warning("[VAE] PyTorch nu e disponibil — skip VAE training")
                return

            # Normalizare
            from sklearn.preprocessing import StandardScaler
            scaler = StandardScaler()
            X_norm = scaler.fit_transform(X).astype(np.float32)
            self._scaler = scaler

            tensor_X = torch.from_numpy(X_norm)
            optimizer = optim.Adam(model.parameters(), lr=1e-3)

            model.train()
            for epoch in range(epochs):
                optimizer.zero_grad()
                recon, mu, logvar = model(tensor_X)
                # Loss = reconstruction + KL divergence
                recon_loss = nn.functional.mse_loss(recon, tensor_X, reduction="sum")
                kl_loss    = -0.5 * torch.sum(1 + logvar - mu.pow(2) - logvar.exp())
                loss       = recon_loss + self.beta * kl_loss
                loss.backward()
                optimizer.step()

            # Calculează threshold din distribuția reconstruction errors pe datele de train
            model.eval()
            with torch.no_grad():
                recon, _, _ = model(tensor_X)
                errors = nn.functional.mse_loss(recon, tensor_X, reduction="none")
                errors = errors.mean(dim=1).numpy()
            self.threshold = float(np.percentile(errors, 95))  # top 5% = UNKNOWN
            self.model     = model
            self._trained  = True
            logger.info(f"[VAE] Antrenare completă. Threshold={self.threshold:.6f}")

        except Exception as e:
            logger.warning(f"[VAE] Training error: {e}")

    def reconstruction_error(self, x: np.ndarray) -> float:
        """Calculează reconstruction error pentru un sample."""
        if not self._trained or self.model is None:
            return 0.0
        try:
            import torch
            import torch.nn as nn

            if self._scaler:
                x_norm = self._scaler.transform(x.reshape(1, -1)).astype(np.float32)
            else:
                x_norm = x.reshape(1, -1).astype(np.float32)

            tensor_x = torch.from_numpy(x_norm)
            self.model.eval()
            with torch.no_grad():
                recon, _, _ = self.model(tensor_x)
                error = nn.functional.mse_loss(recon, tensor_x, reduction="mean")
            return float(error.item())
        except Exception:
            return 0.0

    def detect_regime(self, x: np.ndarray) -> Tuple[str, float]:
        """
        Detectează regimul de piață.
        Returnează ('KNOWN'|'UNKNOWN', reconstruction_error).
        """
        if not self._trained:
            return "KNOWN", 0.0
        error  = self.reconstruction_error(x)
        regime = "UNKNOWN" if error > self.threshold else "KNOWN"
        return regime, error

    def save(self, path: str) -> None:
        """Salvează modelul pe disk."""
        if not self._trained:
            return
        try:
            import torch
            torch.save({
                "model_state": self.model.state_dict(),
                "threshold":   self.threshold,
                "input_dim":   self.input_dim,
                "latent_dim":  self.latent_dim,
                "scaler":      self._scaler,
            }, path)
        except Exception as e:
            logger.debug(f"[VAE] save: {e}")

    def load(self, path: str) -> bool:
        """Încarcă modelul de pe disk."""
        if not os.path.exists(path):
            return False
        try:
            import torch
            checkpoint    = torch.load(path, map_location="cpu")
            self.threshold = float(checkpoint["threshold"])
            self._scaler   = checkpoint.get("scaler")
            model = self._build_model()
            if model:
                model.load_state_dict(checkpoint["model_state"])
                model.eval()
                self.model    = model
                self._trained = True
            return True
        except Exception as e:
            logger.debug(f"[VAE] load: {e}")
            return False


# ─────────────────────────────────────────────────────────────────────────────
#  AGENT RISK MANAGER — INTERFAȚĂ PRINCIPALĂ
# ─────────────────────────────────────────────────────────────────────────────

class AgentRiskManager:
    """
    Agent 3: Risk management + VAE regime detection + decizie finală.

    Combină output-urile de la Agent1 (LLM) și Agent2 (RL),
    aplică filtrele de risc și returnează HybridDecision.
    """

    def __init__(self, config: dict = None):
        self.cfg = {**DEFAULT_RISK_CONFIG, **(config or {})}

        # VAE per index/market
        self._vae: Dict[str, MarketVAE] = {}
        self._vae_trained: Dict[str, bool] = {}
        self._vae_lock = threading.Lock()

        # Tracking daily P&L
        self._daily_pnl: float     = 0.0
        self._daily_pnl_date: date = date.today()
        self._open_positions: int  = 0

    def _get_vae(self, symbol: str) -> MarketVAE:
        """Returnează VAE pentru un simbol (crează dacă nu există)."""
        sym = symbol.upper()
        if sym not in self._vae:
            self._vae[sym] = MarketVAE(input_dim=18, latent_dim=8, beta=1.0)
            # Încearcă să încarce de pe disk
            path = os.path.join(MODELS_DIR, f"{sym}_vae.pt")
            self._vae[sym].load(path)
        return self._vae[sym]

    def train_vae(self, symbol: str, async_mode: bool = True) -> None:
        """Antrenează VAE pentru un simbol pe date istorice."""
        sym = symbol.upper()

        def _do_train():
            try:
                logger.info(f"[RiskManager] Antrenare VAE pentru {sym}...")
                # Importă funcția din agent_rl_ensemble pentru date
                from agent_rl_ensemble import _generate_training_data
                X, _ = _generate_training_data(sym, lookback_days=500)
                if X is None:
                    logger.warning(f"[RiskManager] VAE: date insuf pentru {sym}")
                    return
                vae = self._get_vae(sym)
                vae.train(X, epochs=80)
                # Salvare
                path = os.path.join(MODELS_DIR, f"{sym}_vae.pt")
                vae.save(path)
                with self._vae_lock:
                    self._vae_trained[sym] = True
                logger.info(f"[RiskManager] VAE {sym} antrenat. threshold={vae.threshold:.6f}")
            except Exception as e:
                logger.error(f"[RiskManager] VAE train {sym}: {e}")

        if async_mode:
            threading.Thread(target=_do_train, daemon=True,
                             name=f"VAETrain_{sym}").start()
        else:
            _do_train()

    def _check_risk_limits(self) -> Tuple[bool, str]:
        """
        Verifică limitele de risc zilnice.
        Returnează (allowed, reason).
        """
        # Reset la zi nouă
        if date.today() != self._daily_pnl_date:
            self._daily_pnl      = 0.0
            self._daily_pnl_date = date.today()

        # Limita de pierdere zilnică
        if self._daily_pnl < -self.cfg["max_daily_loss"] * 100:
            return False, f"Daily loss limit atins ({self._daily_pnl:.1f}%)"

        # Max poziții simultane
        if self._open_positions >= self.cfg["max_open_positions"]:
            return False, f"Max {self.cfg['max_open_positions']} poziții simultane atinse"

        return True, ""

    def _calc_position_size(
        self, entry: float, stop_loss: float,
        equity: float, regime: str
    ) -> int:
        """
        Calculează position size bazat pe risk per trade și ATR.
        Formula: qty = (equity * risk_pct) / |entry - stop_loss|
        """
        if entry <= 0 or stop_loss <= 0 or equity <= 0:
            return 1

        risk_per_trade = equity * self.cfg["max_risk_per_trade"]
        sl_distance    = abs(entry - stop_loss)

        if sl_distance < 0.01:
            sl_distance = entry * 0.02   # fallback 2%

        qty = int(risk_per_trade / sl_distance)

        # Reducere 50% în regim necunoscut
        if regime == "UNKNOWN":
            qty = max(1, int(qty * self.cfg["position_size_reduction"]))

        return max(1, min(qty, 500))   # clamp 1-500

    def _get_equity(self) -> float:
        """Preia equity din Alpaca dacă e disponibil, altfel returnează 10000."""
        try:
            from alpaca_executor import get_executor
            exc = get_executor()
            if exc and exc.is_configured():
                acct = exc.get_account_info()
                if acct:
                    return float(acct.get("equity", 10000))
        except Exception:
            pass
        return 10000.0

    def decide(
        self,
        symbol: str,
        llm_signal,    # LLMSignal din agent_llm.py
        rl_signal,     # RLSignal din agent_rl_ensemble.py
        features: Optional[np.ndarray] = None,
    ) -> HybridDecision:
        """
        Decizia finală combinând semnalele Agent1 și Agent2.

        Logica de decizie:
        1. Verifică limitele de risc zilnice
        2. Detectează regimul de piață via VAE
        3. Combină semnalele (vot ponderat: LLM 40%, RL 60%)
        4. Aplică filtrele de confidence per regim
        5. Calculează position size dinamic
        6. Returnează HybridDecision
        """
        sym      = symbol.upper()
        decision = HybridDecision()
        decision.symbol = sym

        # Date din semnale
        llm_dir  = getattr(llm_signal, "direction", "NEUTRAL")
        rl_dir   = getattr(rl_signal,  "direction", "NEUTRAL")
        llm_conf = float(getattr(llm_signal, "confidence", 50))
        rl_conf  = float(getattr(rl_signal,  "confidence", 50))
        price    = float(getattr(rl_signal, "entry_price", 0) or
                         getattr(llm_signal, "entry_price", 0) or 0)

        decision.signal_llm_dir  = llm_dir
        decision.signal_rl_dir   = rl_dir
        decision.llm_confidence  = llm_conf
        decision.rl_confidence   = rl_conf
        decision.entry_price     = price

        # ── 1. Verificare limite risc ─────────────────────────────────────────
        risk_ok, risk_reason = self._check_risk_limits()
        if not risk_ok:
            decision.action         = "PASS"
            decision.blocking_reason = risk_reason
            decision.regime          = "KNOWN"
            return decision

        # ── 2. Detectare regim VAE ────────────────────────────────────────────
        vae = self._get_vae(sym)
        if features is not None:
            regime, regime_score = vae.detect_regime(features)
        else:
            # Folosim features din RL signal dacă sunt disponibile
            feat_dict = getattr(rl_signal, "features", {})
            if feat_dict:
                try:
                    from agent_rl_ensemble import _compute_features
                    feat_arr, _ = _compute_features(sym, lookback_days=60)
                    if feat_arr is not None:
                        regime, regime_score = vae.detect_regime(feat_arr)
                    else:
                        regime, regime_score = "KNOWN", 0.0
                except Exception:
                    regime, regime_score = "KNOWN", 0.0
            else:
                regime, regime_score = "KNOWN", 0.0

        decision.regime       = regime
        decision.regime_score = regime_score
        decision.conservative_mode = (regime == "UNKNOWN")

        # ── 3. Combinare semnale (vot ponderat) ──────────────────────────────
        # Ponderi: LLM=40%, RL=60% (RL e mai precis tehnic)
        W_LLM, W_RL = 0.40, 0.60

        # Scor directional: LONG=+1, SHORT=-1, NEUTRAL=0
        def dir_score(d: str) -> float:
            return 1.0 if d == "LONG" else -1.0 if d == "SHORT" else 0.0

        llm_weighted = dir_score(llm_dir) * llm_conf * W_LLM
        rl_weighted  = dir_score(rl_dir)  * rl_conf  * W_RL
        combined     = llm_weighted + rl_weighted
        # Normalizare la 0-100
        max_possible = (100 * W_LLM + 100 * W_RL)
        final_score  = 50 + (combined / max_possible) * 50
        final_score  = float(np.clip(final_score, 0, 100))
        decision.final_score = round(final_score, 1)

        # Determinare direcție și confidence
        if combined > 10:
            direction  = "LONG"
            confidence = round(50 + abs(combined) / max_possible * 50, 1)
        elif combined < -10:
            direction  = "SHORT"
            confidence = round(50 + abs(combined) / max_possible * 50, 1)
        else:
            direction  = "NEUTRAL"
            confidence = 50.0

        confidence = float(np.clip(confidence, 0, 95))
        decision.direction  = direction
        decision.confidence = confidence

        # ── 4. Filtre de confidence per regim ────────────────────────────────
        min_conf = (self.cfg["min_confidence_unknown"]
                    if regime == "UNKNOWN"
                    else self.cfg["min_confidence"])

        if direction == "NEUTRAL":
            decision.action         = "PASS"
            decision.blocking_reason = "Direcție NEUTRAL (consens insuficient)"
            return decision

        if confidence < min_conf:
            decision.action = "PASS"
            decision.blocking_reason = (
                f"Confidence {confidence:.1f}% < min {min_conf:.0f}%"
                f"{' (regim UNKNOWN)' if regime == 'UNKNOWN' else ''}"
            )
            return decision

        # ── 5. SL și TP (cel mai conservator dintre cele două semnale) ────────
        if direction == "LONG":
            sl_llm = getattr(llm_signal, "stop_loss", 0) or 0
            sl_rl  = getattr(rl_signal,  "stop_loss", 0) or 0
            sl = max(sl_llm, sl_rl) if sl_llm > 0 and sl_rl > 0 else (sl_llm or sl_rl or price * 0.98)
            tp_llm = getattr(llm_signal, "take_profit", 0) or 0
            tp_rl  = getattr(rl_signal,  "take_profit", 0) or 0
            tp = min(tp_llm, tp_rl) if tp_llm > 0 and tp_rl > 0 else (tp_llm or tp_rl or price * 1.04)
        else:  # SHORT
            sl_llm = getattr(llm_signal, "stop_loss", 0) or 0
            sl_rl  = getattr(rl_signal,  "stop_loss", 0) or 0
            sl = min(sl_llm, sl_rl) if sl_llm > 0 and sl_rl > 0 else (sl_llm or sl_rl or price * 1.02)
            tp_llm = getattr(llm_signal, "take_profit", 0) or 0
            tp_rl  = getattr(rl_signal,  "take_profit", 0) or 0
            tp = max(tp_llm, tp_rl) if tp_llm > 0 and tp_rl > 0 else (tp_llm or tp_rl or price * 0.96)

        decision.stop_loss   = round(sl, 4)
        decision.take_profit = round(tp, 4)

        # ── 6. Position sizing ────────────────────────────────────────────────
        equity  = self._get_equity()
        qty     = self._calc_position_size(price, sl, equity, regime)
        decision.position_size = qty

        # ── 7. Acțiune finală ─────────────────────────────────────────────────
        decision.action = "BUY" if direction == "LONG" else "SELL_SHORT"

        logger.info(
            f"[RiskManager] {sym}: {decision.action} conf={confidence:.1f}% "
            f"regime={regime} qty={qty} sl=${sl:.2f} tp=${tp:.2f}"
        )
        return decision

    def register_pnl(self, pnl_pct: float) -> None:
        """Înregistrează P&L pentru tracking daily loss limit."""
        if date.today() != self._daily_pnl_date:
            self._daily_pnl      = 0.0
            self._daily_pnl_date = date.today()
        self._daily_pnl += pnl_pct

    def update_open_positions(self, count: int) -> None:
        """Actualizează numărul de poziții deschise."""
        self._open_positions = max(0, count)


# Instanță singleton
_risk_manager_instance: Optional[AgentRiskManager] = None

def get_risk_manager() -> AgentRiskManager:
    """Returnează instanța singleton AgentRiskManager."""
    global _risk_manager_instance
    if _risk_manager_instance is None:
        _risk_manager_instance = AgentRiskManager()
    return _risk_manager_instance
