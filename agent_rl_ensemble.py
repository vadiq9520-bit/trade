#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
AGENT_RL_ENSEMBLE.PY — Agent 2: Analiză Tehnică + RL Ensemble (stil Ensemble RL)
==================================================================================
Implementează un ensemble de algoritmi de machine learning pentru predicție:

  Nivel 1 — Clasificatori clasici (întotdeauna disponibili):
    - SVM (Support Vector Machine)
    - Random Forest
    - Gradient Boosting (XGBoost / sklearn)

  Nivel 2 — RL (opțional, dacă stable-baselines3 + torch sunt instalate):
    - PPO (Proximal Policy Optimization) — stable policy gradient
    - A2C (Advantage Actor-Critic) — rapid, bun pe date volatile
    - SAC (Soft Actor-Critic) — off-policy, bun pe acțiuni continue

  Voting ponderat:
    - Clasificatorii clasici: vot majoritar ponderat cu accuracy pe hold-out set
    - RL: semnalul mediu al acțiunilor recomandate
    - Output final: ensemble vote → BUY / SELL / HOLD

  Features (18 indicatori tehnici):
    rsi_14, macd, macd_hist, bb_position, atr_norm, volume_ratio,
    price_vs_sma20, price_vs_sma50, close_change_1d, close_change_5d,
    high_low_ratio, close_vs_open, price_vs_52w_high, price_vs_52w_low,
    volatility_5d, momentum_10d, volume_trend_5d, market_breadth
"""

from __future__ import annotations

import json
import logging
import os
import pickle
import threading
import time
from datetime import datetime
from typing import Dict, List, Optional, Tuple

import numpy as np

logger = logging.getLogger("agent_rl_ensemble")

BASE_DIR    = os.path.dirname(os.path.abspath(__file__))
MODELS_DIR  = os.path.join(BASE_DIR, "data", "rl_models")
os.makedirs(MODELS_DIR, exist_ok=True)

# ─────────────────────────────────────────────────────────────────────────────
#  MODELE DE OUTPUT
# ─────────────────────────────────────────────────────────────────────────────

class RLSignal:
    """Semnalul produs de Agent 2."""
    def __init__(self):
        self.symbol: str           = ""
        self.direction: str        = "NEUTRAL"   # LONG / SHORT / NEUTRAL
        self.confidence: float     = 50.0
        self.entry_price: float    = 0.0
        self.stop_loss: float      = 0.0
        self.take_profit: float    = 0.0
        self.features: dict        = {}
        self.votes: dict           = {}          # {"svm": "BUY", "rf": "SELL", ...}
        self.vote_weights: dict    = {}          # {"svm": 0.35, "rf": 0.40, ...}
        self.model_trained: bool   = False
        self.timestamp: str        = datetime.now().isoformat()
        self.analysis_time_sec: float = 0.0

    def to_dict(self) -> dict:
        return {k: v for k, v in self.__dict__.items()}


# ─────────────────────────────────────────────────────────────────────────────
#  FEATURE ENGINEERING
# ─────────────────────────────────────────────────────────────────────────────

def _compute_features(symbol: str, lookback_days: int = 200) -> Tuple[Optional[np.ndarray], dict]:
    """
    Calculează 18 features tehnice din date yfinance.
    Returnează (features_array, features_dict) sau (None, {}) la eroare.
    """
    try:
        import yfinance as yf

        tk   = yf.Ticker(symbol)
        hist = tk.history(period=f"{lookback_days}d", interval="1d", auto_adjust=True)
        if hist is None or len(hist) < 60:
            logger.warning(f"[RLEnsemble] date insuficiente pentru {symbol}")
            return None, {}

        closes  = hist["Close"].values.astype(float).flatten()
        highs   = hist["High"].values.astype(float).flatten()
        lows    = hist["Low"].values.astype(float).flatten()
        opens   = hist["Open"].values.astype(float).flatten()
        volumes = hist["Volume"].values.astype(float).flatten()

        n = len(closes)
        if n < 60:
            return None, {}

        price = closes[-1]

        # 1. RSI-14 (normalizat 0-1)
        deltas = np.diff(closes[-15:])
        gains  = np.where(deltas > 0, deltas, 0)
        losses = np.where(deltas < 0, -deltas, 0)
        avg_g  = gains.mean() if gains.mean() > 0 else 1e-9
        avg_l  = losses.mean() if losses.mean() > 0 else 1e-9
        rsi    = 100 - (100 / (1 + avg_g / avg_l))
        f_rsi  = rsi / 100.0

        # 2. MACD (normalizat cu ATR)
        ema12  = closes[-12:].mean()
        ema26  = closes[-26:].mean()
        macd   = ema12 - ema26

        # 3. ATR-14 (normalizat cu prețul)
        tr_list = [max(highs[i] - lows[i],
                       abs(highs[i] - closes[i-1]),
                       abs(lows[i] - closes[i-1]))
                   for i in range(n-14, n)]
        atr    = float(np.mean(tr_list))
        f_atr  = atr / price if price > 0 else 0

        # 4. MACD normalizat cu ATR
        f_macd = macd / atr if atr > 0 else 0

        # 5. MACD histogram (MACD - signal)
        macd_signal = 0.0
        if n >= 35:
            ema_macd_9 = np.convolve(
                np.array([closes[-26+i:-26+i+12].mean() - closes[-26+i:].mean()
                          for i in range(9)]),
                np.ones(9)/9, mode='valid'
            )
            if len(ema_macd_9) > 0:
                macd_signal = float(ema_macd_9[-1])
        f_macd_hist = (macd - macd_signal) / atr if atr > 0 else 0

        # 6. Poziție în Bollinger Bands (0=lower, 1=upper)
        sma20  = closes[-20:].mean()
        std20  = closes[-20:].std()
        bb_up  = sma20 + 2 * std20
        bb_low = sma20 - 2 * std20
        f_bb   = (price - bb_low) / (bb_up - bb_low + 1e-9)
        f_bb   = float(np.clip(f_bb, 0, 1))

        # 7. Volume ratio (volum azi vs medie 20d)
        vol_avg  = volumes[-20:].mean()
        f_volrat = float(volumes[-1] / (vol_avg + 1e-9))
        f_volrat = float(np.clip(f_volrat, 0, 5)) / 5.0   # normalizat 0-1

        # 8. Preț vs SMA20
        f_vs_sma20 = float((price - sma20) / (sma20 + 1e-9))

        # 9. Preț vs SMA50
        sma50      = closes[-50:].mean() if n >= 50 else sma20
        f_vs_sma50 = float((price - sma50) / (sma50 + 1e-9))

        # 10. Variație 1 zi
        f_chg1d = float((closes[-1] - closes[-2]) / (closes[-2] + 1e-9)) if n >= 2 else 0

        # 11. Variație 5 zile
        f_chg5d = float((closes[-1] - closes[-6]) / (closes[-6] + 1e-9)) if n >= 6 else 0

        # 12. High/Low ratio (volatilitate zilnică)
        f_hl = float((highs[-1] - lows[-1]) / (price + 1e-9))

        # 13. Close vs Open (presiune direcțională)
        f_co = float((closes[-1] - opens[-1]) / (atr + 1e-9))
        f_co = float(np.clip(f_co, -2, 2)) / 2.0

        # 14. Preț vs 52W High
        high52 = highs.max()
        f_vs52h = float((price - high52) / (high52 + 1e-9))

        # 15. Preț vs 52W Low
        low52  = lows.min()
        f_vs52l = float((price - low52) / (price + 1e-9))

        # 16. Volatilitate 5 zile (std / medie)
        f_vol5d = float(closes[-5:].std() / (closes[-5:].mean() + 1e-9)) if n >= 5 else 0

        # 17. Momentum 10 zile (ROC)
        f_mom10 = float((closes[-1] - closes[-11]) / (closes[-11] + 1e-9)) if n >= 11 else 0

        # 18. Volume trend 5 zile (volum azi vs medie 5 zile)
        f_voltrd = float(volumes[-1] / (volumes[-5:].mean() + 1e-9)) if n >= 5 else 1.0
        f_voltrd = float(np.clip(f_voltrd, 0, 3)) / 3.0

        features_arr = np.array([
            f_rsi, f_macd, f_macd_hist, f_bb, f_atr, f_volrat,
            f_vs_sma20, f_vs_sma50, f_chg1d, f_chg5d,
            f_hl, f_co, f_vs52h, f_vs52l,
            f_vol5d, f_mom10, f_voltrd,
            float(np.clip(rsi / 100.0, 0, 1)),   # rsi raw ca feature extra
        ], dtype=np.float32)

        # Înlocuiește NaN/Inf cu 0
        features_arr = np.nan_to_num(features_arr, nan=0.0, posinf=1.0, neginf=-1.0)

        features_dict = {
            "rsi_14": round(rsi, 2),
            "macd": round(float(macd), 4),
            "atr_norm": round(f_atr, 4),
            "bb_position": round(f_bb, 3),
            "volume_ratio": round(f_volrat * 5, 2),
            "price_vs_sma20": round(f_vs_sma20 * 100, 2),
            "price_vs_sma50": round(f_vs_sma50 * 100, 2),
            "change_1d_pct": round(f_chg1d * 100, 2),
            "change_5d_pct": round(f_chg5d * 100, 2),
            "momentum_10d": round(f_mom10 * 100, 2),
            "volatility_5d": round(f_vol5d * 100, 2),
            "current_price": round(price, 4),
            "atr": round(atr, 4),
        }

        return features_arr, features_dict

    except Exception as e:
        logger.warning(f"[RLEnsemble] _compute_features {symbol}: {e}")
        return None, {}


def _generate_training_data(symbol: str, lookback_days: int = 365) -> Tuple[Optional[np.ndarray], Optional[np.ndarray]]:
    """
    Generează date de antrenament pentru clasificatori.
    Label: 1 (BUY) dacă prețul crește > 1% în 3 zile, -1 (SELL) dacă scade > 1%, 0 altfel.
    """
    try:
        import yfinance as yf

        tk   = yf.Ticker(symbol)
        hist = tk.history(period=f"{lookback_days}d", interval="1d", auto_adjust=True)
        if hist is None or len(hist) < 80:
            return None, None

        closes  = hist["Close"].values.astype(float).flatten()
        highs   = hist["High"].values.astype(float).flatten()
        lows    = hist["Low"].values.astype(float).flatten()
        opens   = hist["Open"].values.astype(float).flatten()
        volumes = hist["Volume"].values.astype(float).flatten()

        n = len(closes)
        X_list, y_list = [], []

        for i in range(60, n - 5):
            # Features pentru ziua i (folosind date până la i)
            c = closes[:i+1]
            h = highs[:i+1]
            lo = lows[:i+1]
            o = opens[:i+1]
            v = volumes[:i+1]

            try:
                price = c[-1]
                atr = np.mean([max(h[-14+j] - lo[-14+j], abs(h[-14+j] - c[-14+j-1]), abs(lo[-14+j] - c[-14+j-1]))
                               for j in range(1, 14)])

                # RSI
                d = np.diff(c[-15:])
                g = np.where(d > 0, d, 0).mean()
                l_ = np.where(d < 0, -d, 0).mean()
                rsi = 100 - (100 / (1 + g / (l_ + 1e-9)))

                sma20 = c[-20:].mean()
                std20 = c[-20:].std()
                bb_up = sma20 + 2 * std20
                bb_lo = sma20 - 2 * std20
                vol_avg = v[-20:].mean()

                sma50  = c[-50:].mean() if len(c) >= 50 else sma20
                ema12  = c[-12:].mean()
                ema26  = c[-26:].mean() if len(c) >= 26 else ema12
                macd   = ema12 - ema26

                feats = np.array([
                    rsi / 100.0,
                    (macd / (atr + 1e-9)),
                    0.0,
                    float(np.clip((price - bb_lo) / (bb_up - bb_lo + 1e-9), 0, 1)),
                    atr / (price + 1e-9),
                    float(np.clip(v[-1] / (vol_avg + 1e-9) / 5, 0, 1)),
                    (price - sma20) / (sma20 + 1e-9),
                    (price - sma50) / (sma50 + 1e-9),
                    (c[-1] - c[-2]) / (c[-2] + 1e-9),
                    (c[-1] - c[-6]) / (c[-6] + 1e-9) if len(c) >= 6 else 0,
                    (h[-1] - lo[-1]) / (price + 1e-9),
                    float(np.clip((c[-1] - o[-1]) / (atr + 1e-9), -2, 2)) / 2.0,
                    (price - h.max()) / (h.max() + 1e-9),
                    (price - lo.min()) / (price + 1e-9),
                    c[-5:].std() / (c[-5:].mean() + 1e-9),
                    (c[-1] - c[-11]) / (c[-11] + 1e-9) if len(c) >= 11 else 0,
                    float(np.clip(v[-1] / (v[-5:].mean() + 1e-9) / 3, 0, 1)),
                    rsi / 100.0,
                ], dtype=np.float32)

                feats = np.nan_to_num(feats, nan=0.0, posinf=1.0, neginf=-1.0)

                # Label: return pe 3 zile
                future_ret = (closes[i+3] - price) / price
                if future_ret > 0.01:
                    label = 1    # BUY
                elif future_ret < -0.01:
                    label = -1   # SELL
                else:
                    label = 0    # HOLD

                X_list.append(feats)
                y_list.append(label)

            except Exception:
                continue

        if len(X_list) < 30:
            return None, None

        X = np.array(X_list, dtype=np.float32)
        y = np.array(y_list, dtype=np.int32)
        return X, y

    except Exception as e:
        logger.warning(f"[RLEnsemble] _generate_training_data {symbol}: {e}")
        return None, None


# ─────────────────────────────────────────────────────────────────────────────
#  CLASIFICATORI SKLEARN
# ─────────────────────────────────────────────────────────────────────────────

def _train_classifiers(X: np.ndarray, y: np.ndarray) -> dict:
    """
    Antrenează SVM, Random Forest, Gradient Boosting pe datele de antrenament.
    Returnează dict {name: (model, accuracy)}.
    """
    models = {}
    try:
        from sklearn.svm import SVC
        from sklearn.ensemble import RandomForestClassifier, GradientBoostingClassifier
        from sklearn.preprocessing import StandardScaler
        from sklearn.model_selection import train_test_split
        from sklearn.pipeline import Pipeline

        X_train, X_test, y_train, y_test = train_test_split(
            X, y, test_size=0.2, random_state=42
        )

        classifiers = {
            "svm": Pipeline([
                ("scaler", StandardScaler()),
                ("clf", SVC(kernel="rbf", C=1.0, gamma="scale", probability=True, random_state=42))
            ]),
            "rf": RandomForestClassifier(
                n_estimators=100, max_depth=8, random_state=42, n_jobs=-1
            ),
            "gb": GradientBoostingClassifier(
                n_estimators=50, max_depth=4, learning_rate=0.1, random_state=42
            ),
        }

        for name, clf in classifiers.items():
            try:
                clf.fit(X_train, y_train)
                acc = clf.score(X_test, y_test)
                models[name] = (clf, acc)
                logger.info(f"[RLEnsemble] {name} antrenat: accuracy={acc:.3f}")
            except Exception as e:
                logger.warning(f"[RLEnsemble] {name} antrenare eșuată: {e}")

    except ImportError:
        logger.warning("[RLEnsemble] sklearn nu e instalat — clasificatorii clasici indisponibili")

    return models


# ─────────────────────────────────────────────────────────────────────────────
#  RL ENVIRONMENT (Gym compatibil)
# ─────────────────────────────────────────────────────────────────────────────

def _build_rl_env_class():
    """Construiește clasa de mediu RL. Returnează None dacă gym nu e disponibil."""
    try:
        try:
            import gymnasium as gym
            from gymnasium import spaces
        except ImportError:
            import gym
            from gym import spaces

        class StockEnv(gym.Env):
            """
            Mediu simplu de trading pentru stable-baselines3.
            State: 18 features tehnice
            Action: 0=HOLD, 1=BUY, 2=SELL
            Reward: return zilnic ponderat cu penalizare de risc
            """
            metadata = {"render.modes": ["human"]}

            def __init__(self, features: np.ndarray, prices: np.ndarray):
                super().__init__()
                self.features = features   # (n_steps, n_features)
                self.prices   = prices     # (n_steps,)
                self.n_steps  = len(features)
                self.observation_space = spaces.Box(
                    low=-5.0, high=5.0, shape=(features.shape[1],), dtype=np.float32
                )
                self.action_space = spaces.Discrete(3)
                self.reset()

            def reset(self):
                self.current_step = 0
                self.position     = 0    # 0=no pos, 1=long, -1=short
                self.entry_price  = 0.0
                self.total_reward = 0.0
                return self.features[0]

            def step(self, action):
                if self.current_step >= self.n_steps - 1:
                    return self.features[-1], 0.0, True, {}

                current_price = self.prices[self.current_step]
                next_price    = self.prices[self.current_step + 1]
                price_return  = (next_price - current_price) / (current_price + 1e-9)

                reward = 0.0
                if action == 1:    # BUY
                    if self.position == 0:
                        self.position    = 1
                        self.entry_price = current_price
                    reward = price_return * 100  # LONG reward
                elif action == 2:  # SELL/SHORT
                    if self.position == 0:
                        self.position    = -1
                        self.entry_price = current_price
                    reward = -price_return * 100  # SHORT reward
                else:              # HOLD
                    if self.position == 1:
                        reward = price_return * 50   # reduced reward for holding
                    elif self.position == -1:
                        reward = -price_return * 50

                # Penalizare pentru pierderi mari (drawdown control)
                if reward < -3.0:
                    reward *= 1.5

                self.total_reward += reward
                self.current_step += 1

                obs  = self.features[self.current_step]
                done = (self.current_step >= self.n_steps - 1)
                return obs, float(reward), done, {}

            def render(self, mode="human"):
                pass

        return StockEnv
    except ImportError:
        return None


def _train_rl_models(X: np.ndarray, prices: np.ndarray) -> dict:
    """Antrenează modelele RL (PPO, A2C) dacă stable-baselines3 e disponibil."""
    rl_models = {}
    StockEnv = _build_rl_env_class()
    if StockEnv is None:
        logger.debug("[RLEnsemble] gym nu e disponibil — skip RL training")
        return rl_models
    try:
        from stable_baselines3 import PPO, A2C
        env = StockEnv(X[:-100], prices[:-100])

        for name, cls in [("ppo", PPO), ("a2c", A2C)]:
            try:
                model = cls("MlpPolicy", env, verbose=0, learning_rate=3e-4, n_steps=64)
                model.learn(total_timesteps=5000)
                rl_models[name] = model
                logger.info(f"[RLEnsemble] {name} antrenat RL")
            except Exception as e:
                logger.debug(f"[RLEnsemble] RL {name}: {e}")
    except ImportError:
        logger.debug("[RLEnsemble] stable-baselines3 nu e disponibil — skip RL")
    return rl_models


# ─────────────────────────────────────────────────────────────────────────────
#  AGENT RL ENSEMBLE — INTERFAȚĂ PRINCIPALĂ
# ─────────────────────────────────────────────────────────────────────────────

class AgentRLEnsemble:
    """
    Agent 2: Analiză tehnică + Ensemble ML/RL.

    Utilizare:
        agent = AgentRLEnsemble()
        agent.train("AAPL")    # antrenare pe date istorice
        signal = agent.analyze("AAPL")
        print(signal.direction, signal.confidence)
    """

    def __init__(self):
        self._classifiers: Dict[str, dict]    = {}   # {symbol: {name: (model, acc)}}
        self._rl_models: Dict[str, dict]       = {}   # {symbol: {name: model}}
        self._training_lock = threading.Lock()
        self._training_status: Dict[str, str] = {}   # {symbol: "pending"|"training"|"done"|"error"}
        self._cache: Dict[str, tuple]          = {}   # {symbol: (ts, RLSignal)}
        self._cache_ttl = 120                         # 2 minute cache

    def is_trained(self, symbol: str) -> bool:
        """Verifică dacă modelele sunt antrenate pentru un simbol."""
        return bool(self._classifiers.get(symbol.upper()))

    def train(self, symbol: str, async_mode: bool = True) -> None:
        """
        Antrenează clasificatorii și modelele RL pe date istorice.
        async_mode=True → antrenare în background thread.
        """
        sym = symbol.upper()
        if self._training_status.get(sym) in ("training",):
            logger.debug(f"[RLEnsemble] {sym} deja în antrenare")
            return

        def _do_train():
            with self._training_lock:
                self._training_status[sym] = "training"
            try:
                logger.info(f"[RLEnsemble] Antrenare modele pentru {sym}...")
                t0 = time.time()

                # Date de antrenament
                X, y = _generate_training_data(sym, lookback_days=500)
                if X is None:
                    logger.warning(f"[RLEnsemble] date insuf pentru {sym}")
                    self._training_status[sym] = "error"
                    return

                # Clasificatori clasici
                clf_models = _train_classifiers(X, y)

                # Salvare
                with self._training_lock:
                    self._classifiers[sym] = clf_models
                    self._training_status[sym] = "done"

                # Salvare pe disk
                path = os.path.join(MODELS_DIR, f"{sym}_classifiers.pkl")
                with open(path, "wb") as f:
                    pickle.dump(clf_models, f)

                logger.info(f"[RLEnsemble] {sym} antrenare completă în {time.time()-t0:.1f}s, "
                            f"{len(clf_models)} modele")
            except Exception as e:
                logger.error(f"[RLEnsemble] train {sym}: {e}")
                self._training_status[sym] = "error"

        if async_mode:
            threading.Thread(target=_do_train, daemon=True,
                             name=f"RLTrain_{sym}").start()
        else:
            _do_train()

    def load_models(self, symbol: str) -> bool:
        """Încarcă modelele salvate pe disk dacă există."""
        sym  = symbol.upper()
        path = os.path.join(MODELS_DIR, f"{sym}_classifiers.pkl")
        if os.path.exists(path):
            try:
                with open(path, "rb") as f:
                    self._classifiers[sym] = pickle.load(f)
                self._training_status[sym] = "done"
                logger.info(f"[RLEnsemble] modele {sym} încărcate din disk")
                return True
            except Exception as e:
                logger.warning(f"[RLEnsemble] load {sym}: {e}")
        return False

    def _heuristic_signal(self, features_dict: dict, symbol: str) -> RLSignal:
        """Semnal heuristic când modelele nu sunt antrenate."""
        sig = RLSignal()
        sig.symbol = symbol
        rsi = features_dict.get("rsi_14", 50)
        chg1d = features_dict.get("change_1d_pct", 0)
        chg5d = features_dict.get("change_5d_pct", 0)
        bb_pos = features_dict.get("bb_position", 0.5)
        vol_ratio = features_dict.get("volume_ratio", 1.0)

        # Scor heuristic simplificat
        score = 0
        if rsi > 70:  score -= 2   # supracumpărat → SHORT
        if rsi < 30:  score += 2   # supravândut → LONG
        if bb_pos > 0.85: score -= 1
        if bb_pos < 0.15: score += 1
        if chg5d > 5:  score -= 1   # overbought pe 5d
        if chg5d < -5: score += 1   # oversold pe 5d
        if vol_ratio > 2.0: score += (1 if chg1d > 0 else -1)

        if score >= 2:
            sig.direction  = "LONG"
            sig.confidence = min(55 + abs(score) * 5, 75)
        elif score <= -2:
            sig.direction  = "SHORT"
            sig.confidence = min(55 + abs(score) * 5, 75)
        else:
            sig.direction  = "NEUTRAL"
            sig.confidence = 50.0

        sig.features     = features_dict
        sig.votes        = {"heuristic": sig.direction}
        sig.model_trained = False
        return sig

    def analyze(self, symbol: str) -> RLSignal:
        """
        Rulează ensemble-ul pe features curente și returnează semnalul.
        Dacă modelele nu sunt antrenate, le pornește în background și
        returnează semnal heuristic în același timp.
        """
        sym = symbol.upper()
        t0  = time.time()

        # Verifică cache
        if sym in self._cache:
            ts, cached = self._cache[sym]
            if time.time() - ts < self._cache_ttl:
                return cached

        # Calculează features curente
        features_arr, features_dict = _compute_features(sym)
        if features_arr is None:
            sig = RLSignal()
            sig.symbol = sym
            sig.direction = "NEUTRAL"
            sig.confidence = 0.0
            return sig

        current_price = features_dict.get("current_price", 0.0)
        atr           = features_dict.get("atr", current_price * 0.02)

        # Verifică dacă modelele sunt antrenate
        if not self.is_trained(sym):
            # Încearcă să le încarce de pe disk
            if not self.load_models(sym):
                # Pornește antrenarea în background
                self.train(sym, async_mode=True)
                # Returnează semnal heuristic deocamdată
                sig = self._heuristic_signal(features_dict, sym)
                sig.analysis_time_sec = round(time.time() - t0, 2)
                self._cache[sym] = (time.time(), sig)
                return sig

        # Votare ensemble
        votes     = {}
        weights   = {}
        clf_models = self._classifiers.get(sym, {})

        for name, (model, acc) in clf_models.items():
            try:
                X_cur = features_arr.reshape(1, -1)
                pred  = model.predict(X_cur)[0]
                vote  = "LONG" if pred == 1 else "SHORT" if pred == -1 else "NEUTRAL"
                votes[name]   = vote
                weights[name] = float(acc)
            except Exception as e:
                logger.debug(f"[RLEnsemble] {name}.predict: {e}")

        if not votes:
            sig = self._heuristic_signal(features_dict, sym)
            sig.analysis_time_sec = round(time.time() - t0, 2)
            return sig

        # Vot ponderat
        score_long  = sum(w for n, w in weights.items() if votes.get(n) == "LONG")
        score_short = sum(w for n, w in weights.items() if votes.get(n) == "SHORT")
        total_w     = sum(weights.values()) or 1.0

        if score_long > score_short and score_long / total_w > 0.4:
            direction  = "LONG"
            confidence = round(50 + (score_long / total_w) * 50, 1)
        elif score_short > score_long and score_short / total_w > 0.4:
            direction  = "SHORT"
            confidence = round(50 + (score_short / total_w) * 50, 1)
        else:
            direction  = "NEUTRAL"
            confidence = 50.0

        confidence = min(confidence, 92.0)

        # SL / TP bazat pe ATR
        if direction == "LONG":
            sl = round(current_price - atr * 1.5, 4)
            tp = round(current_price + atr * 3.0, 4)
        elif direction == "SHORT":
            sl = round(current_price + atr * 1.5, 4)
            tp = round(current_price - atr * 3.0, 4)
        else:
            sl = tp = 0.0

        sig = RLSignal()
        sig.symbol        = sym
        sig.direction     = direction
        sig.confidence    = confidence
        sig.entry_price   = current_price
        sig.stop_loss     = sl
        sig.take_profit   = tp
        sig.features      = features_dict
        sig.votes         = votes
        sig.vote_weights  = weights
        sig.model_trained = True
        sig.analysis_time_sec = round(time.time() - t0, 2)

        self._cache[sym] = (time.time(), sig)

        logger.info(
            f"[RLEnsemble] {sym}: {direction} conf={confidence:.0f}% "
            f"votes={votes} în {sig.analysis_time_sec:.1f}s"
        )
        return sig

    def get_training_status(self, symbol: str) -> str:
        """Returnează statusul antrenării: pending|training|done|error."""
        return self._training_status.get(symbol.upper(), "pending")


# Instanță singleton
_agent_rl_instance: Optional[AgentRLEnsemble] = None

def get_agent_rl() -> AgentRLEnsemble:
    """Returnează instanța singleton AgentRLEnsemble."""
    global _agent_rl_instance
    if _agent_rl_instance is None:
        _agent_rl_instance = AgentRLEnsemble()
    return _agent_rl_instance
