from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
import hashlib
import html
import logging
from pathlib import Path
import urllib.parse
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse
from pydantic import BaseModel
import yfinance as yf
import dukascopy_python as duka
from dukascopy_python import instruments as duka_ins
import numpy as np
import pandas as pd
import math
import json
import time
import threading
import urllib.error
import urllib.request

logging.getLogger("dukascopy").setLevel(logging.WARNING)

BASE_DIR = Path(__file__).resolve().parent
ALERTS_CONFIG_PATH = BASE_DIR / "alerts_config.json"
ALERTS_STATE_PATH = BASE_DIR / "alerts_state.json"

_WATCHER_STOP = threading.Event()
_WATCHER_WAKE = threading.Event()


@asynccontextmanager
async def app_lifespan(_app: FastAPI):
    _WATCHER_STOP.clear()
    worker = threading.Thread(target=_alert_watcher_loop, name="limit-alert-watcher", daemon=True)
    worker.start()
    try:
        yield
    finally:
        _WATCHER_STOP.set()
        _WATCHER_WAKE.set()


app = FastAPI(title="Local Market Toolset", lifespan=app_lifespan)

# Thread-safe TTL cache v paměti s deduplikací souběžných dotazů (chrání před rate-limity a zrychluje UI)
_CACHE: dict[str, tuple[float, object]] = {}
_CACHE_LOCK = threading.Lock()
_INFLIGHT_LOCKS: dict[str, threading.Lock] = {}


def _get_inflight_lock(key: str) -> threading.Lock:
    with _CACHE_LOCK:
        lock = _INFLIGHT_LOCKS.get(key)
        if lock is None:
            lock = threading.Lock()
            _INFLIGHT_LOCKS[key] = lock
        return lock


def cached_call(key: str, ttl_seconds: float, loader, force_refresh: bool = False):
    if not force_refresh:
        now = time.monotonic()
        with _CACHE_LOCK:
            entry = _CACHE.get(key)
            if entry is not None and (now - entry[0]) < ttl_seconds:
                return entry[1]

    key_lock = _get_inflight_lock(key)
    with key_lock:
        now = time.monotonic()
        with _CACHE_LOCK:
            entry = _CACHE.get(key)
            if entry is not None:
                age = now - entry[0]
                if (not force_refresh and age < ttl_seconds) or (force_refresh and age < 5.0):
                    return entry[1]

        value = loader()
        with _CACHE_LOCK:
            _CACHE[key] = (time.monotonic(), value)
        return value


def get_stale_cache(key: str):
    with _CACHE_LOCK:
        entry = _CACHE.get(key)
        return entry[1] if entry is not None else None


# ==============================================================================
# STRATEGIE P4: AKTIVNÍ 4H + 1D HYBRID (Dukascopy ECN Spot · FTMO/OANDA NY-Close)
# - 20 FX (MOJE): 1D NY-Close S&D + 1D EMA200 (SL 0 %, TP 1:2R, platnost 180 dnů)
# - 7 IS-ověřených FX navíc: 4H NY-Close S&D + FVG + BOS + 1D EMA200 (SL 0 %, 50 dnů)
# - XAUUSD (TOFÍK): Spot XAU/USD · 4H NY-Close Donchian 30/15 Trailing + 1D EMA200 (SL 2×ATR)
# - US100.CASH (TOFÍK): Spot USATECH.IDX/USD · 4H Vol >= 1.2× + S&D + 1D EMA200 (SL +20 %, TP 1:3R)
# - BTCUSD (TOFÍK): Spot BTC/USD · 4H UTC BB/KC Volatility Squeeze + 3×ATR Chandelier Trailing + 1D EMA200 (SL 2×ATR)
# - FTMO $10k Risk Guard (C1+): Risk $50 (0,5 %) · 4+1+1 sloty (max. 4 FX+US + XAU + BTC samostatně) · Trvalé smazání kolize B[Entry..SL] v A[SL..TP] · 4h SL cooldown · Kor. zámek OFF
# ==============================================================================
STRATEGY_VERSION = "P4_v2_NY"
TRACKER_SCHEMA_VERSION = 1
MAX_CONCURRENT_POSITIONS = 4
XAU_SEPARATE_SLOT = True          # 4+1+1: limit 4 aktivních pozic platí jen pro FX + US100, XAUUSD běží v samostatném slotu
BTC_SEPARATE_SLOT = True          # 4+1+1: BTCUSD 4H BB/KC Squeeze běží v samostatném slotu
RECOMMENDED_RISK_USD = 50
US100_TP_R = 3.0                  # Ověřeno 3Y backtestem 2024–2026: US100 TP 1:3R (+48R vs +26R při 2R, PF 2.14)
SAME_PAIR_LOCK = True             # Max. 1 aktivní pozice na jednom páru napříč 1D + 4H; maže trvale jen zóny B[Entry..SL] kolidující s A[SL..TP]
SAME_PAIR_SL_COOLDOWN_HOURS = 4   # 4h cooldown na stejném páru po zásahu SL (chrání před kaskádovým výplachem)
CORR_GROUP_LOCK = False           # C1: tvrdý korelační zámek vypnut (backtest: +30R, 94.2 % MC)
MAX_ZONE_AGE_DAYS_4H = 50
MAX_ZONE_AGE_DAYS_1D = 180
MAX_ALERT_ATR_DISTANCE = 2.5      # Staré odemčené zóny > 2.5× ATR nepípají, dokud se k nim cena nepřiblíží

# Výchozí 3letý zero-lookahead backtest P4 + US100 3R + BTC Squeeze (2024–2026): celkem +233.1R (přičítají se živé výstupy)
BACKTEST_BASE_R = {
    "FX": 105.0,
    "XAU": 52.0,
    "US": 48.0,
    "BTC": 28.1,
}

# 7 IS-vybraných FX párů ověřených pro 4H FVG + BOS (vedle 1D S&D)
FX_4H_FB_PAIRS = {"EURCAD", "GBPJPY", "EURJPY", "NZDUSD", "EURCHF", "GBPCHF", "GBPUSD"}

WATCHLIST = [
    # 7 Majors
    {"key": "EURUSD",     "yf": "EURUSD=X", "duka": duka_ins.I_EUR_USD,         "group": "MOJE",  "is_forex": True,  "mode": "fx_p4"},
    {"key": "GBPUSD",     "yf": "GBPUSD=X", "duka": duka_ins.I_GBP_USD,         "group": "MOJE",  "is_forex": True,  "mode": "fx_p4"},
    {"key": "USDJPY",     "yf": "USDJPY=X", "duka": duka_ins.I_USD_JPY,         "group": "MOJE",  "is_forex": True,  "mode": "fx_p4"},
    {"key": "USDCHF",     "yf": "USDCHF=X", "duka": duka_ins.I_USD_CHF,         "group": "MOJE",  "is_forex": True,  "mode": "fx_p4"},
    {"key": "USDCAD",     "yf": "USDCAD=X", "duka": duka_ins.I_USD_CAD,         "group": "MOJE",  "is_forex": True,  "mode": "fx_p4"},
    {"key": "AUDUSD",     "yf": "AUDUSD=X", "duka": duka_ins.I_AUD_USD,         "group": "MOJE",  "is_forex": True,  "mode": "fx_p4"},
    {"key": "NZDUSD",     "yf": "NZDUSD=X", "duka": duka_ins.I_NZD_USD,         "group": "MOJE",  "is_forex": True,  "mode": "fx_p4"},
    # 13 Liquid Crosses
    {"key": "EURGBP",     "yf": "EURGBP=X", "duka": duka_ins.I_EUR_GBP,         "group": "MOJE",  "is_forex": True,  "mode": "fx_p4"},
    {"key": "EURCAD",     "yf": "EURCAD=X", "duka": duka_ins.I_EUR_CAD,         "group": "MOJE",  "is_forex": True,  "mode": "fx_p4"},
    {"key": "EURJPY",     "yf": "EURJPY=X", "duka": duka_ins.I_EUR_JPY,         "group": "MOJE",  "is_forex": True,  "mode": "fx_p4"},
    {"key": "EURCHF",     "yf": "EURCHF=X", "duka": duka_ins.I_EUR_CHF,         "group": "MOJE",  "is_forex": True,  "mode": "fx_p4"},
    {"key": "EURAUD",     "yf": "EURAUD=X", "duka": duka_ins.I_EUR_AUD,         "group": "MOJE",  "is_forex": True,  "mode": "fx_p4"},
    {"key": "EURNZD",     "yf": "EURNZD=X", "duka": duka_ins.I_EUR_NZD,         "group": "MOJE",  "is_forex": True,  "mode": "fx_p4"},
    {"key": "GBPJPY",     "yf": "GBPJPY=X", "duka": duka_ins.I_GBP_JPY,         "group": "MOJE",  "is_forex": True,  "mode": "fx_p4"},
    {"key": "GBPCAD",     "yf": "GBPCAD=X", "duka": duka_ins.I_GBP_CAD,         "group": "MOJE",  "is_forex": True,  "mode": "fx_p4"},
    {"key": "GBPAUD",     "yf": "GBPAUD=X", "duka": duka_ins.I_GBP_AUD,         "group": "MOJE",  "is_forex": True,  "mode": "fx_p4"},
    {"key": "GBPCHF",     "yf": "GBPCHF=X", "duka": duka_ins.I_GBP_CHF,         "group": "MOJE",  "is_forex": True,  "mode": "fx_p4"},
    {"key": "AUDJPY",     "yf": "AUDJPY=X", "duka": duka_ins.I_AUD_JPY,         "group": "MOJE",  "is_forex": True,  "mode": "fx_p4"},
    {"key": "AUDCAD",     "yf": "AUDCAD=X", "duka": duka_ins.I_AUD_CAD,         "group": "MOJE",  "is_forex": True,  "mode": "fx_p4"},
    {"key": "CADJPY",     "yf": "CADJPY=X", "duka": duka_ins.I_CAD_JPY,         "group": "MOJE",  "is_forex": True,  "mode": "fx_p4"},
    # TOFÍK (Zlato, Nasdaq, BTC)
    {"key": "XAUUSD",     "yf": "GC=F",     "duka": duka_ins.I_XAU_USD,         "group": "TOFÍK", "is_forex": False, "mode": "xau_donchian"},
    {"key": "US100.CASH", "yf": "NQ=F",     "duka": duka_ins.I_USATECH_IDX_USD, "group": "TOFÍK", "is_forex": False, "mode": "us100_vol_sd"},
    {"key": "BTCUSD",     "yf": "BTC-USD",  "duka": duka_ins.I_BTC_USD,         "group": "TOFÍK", "is_forex": False, "mode": "btc_squeeze"},
]

MY_FOREX_PAIRS = {item["yf"]: item["key"] for item in WATCHLIST if item["is_forex"]}
WATCHLIST_BY_YF = {item["yf"]: item for item in WATCHLIST}
ALLOWED_CALENDAR_COUNTRIES = {"EUR", "USD", "GBP", "JPY", "AUD", "NZD", "CAD", "CHF", "All"}

# Ověřené korelační shluky napříč všemi 20 FX páry (shodné s backtestem P4)
CORR_GROUPS = {
    "EURUSD": "USD-EUR", "USDCHF": "USD-EUR", "GBPUSD": "USD-EUR", "EURCHF": "USD-EUR",
    "USDCAD": "USD-CAD",
    "EURCAD": "CAD-CROSS", "GBPCAD": "CAD-CROSS", "AUDCAD": "CAD-CROSS",
    "USDJPY": "JPY", "EURJPY": "JPY", "GBPJPY": "JPY", "AUDJPY": "JPY", "CADJPY": "JPY",
    "AUDUSD": "AUD-NZD", "NZDUSD": "AUD-NZD",
    "EURAUD": "AUD-CROSS", "GBPAUD": "AUD-CROSS", "EURNZD": "AUD-CROSS",
    "EURGBP": "EURGBP",
    "GBPCHF": "GBPCHF",
}


def get_decimals(symbol: str, price: float) -> int:
    if symbol.endswith("=X"):
        return 3 if "JPY" in symbol or price > 50 else 5
    return 2


def get_pip_multiplier(symbol: str) -> tuple[float, str]:
    if symbol.endswith("=X"):
        return (100.0 if "JPY" in symbol else 10000.0), "pipů"
    return 1.0, "b."


def format_chart_time(ts: pd.Timestamp, intraday: bool):
    if intraday:
        return int((ts - pd.Timestamp("1970-01-01")) // pd.Timedelta("1s"))
    return ts.strftime("%Y-%m-%d")


def normalize_ohlc_df(df: pd.DataFrame, is_forex: bool = False, normalize_date: bool = True) -> pd.DataFrame:
    if df is None or df.empty:
        return pd.DataFrame()
    if isinstance(df.columns, pd.MultiIndex):
        df = df.droplevel(-1, axis=1)
    required = ["Open", "High", "Low", "Close"]
    if not all(col in df.columns for col in required):
        return pd.DataFrame()
    cols = required + (["Volume"] if "Volume" in df.columns else [])
    out = df[cols].dropna(subset=required).copy()
    if out.empty:
        return out
    idx = pd.to_datetime(out.index)
    if idx.tz is not None:
        idx = idx.tz_convert("UTC").tz_localize(None) if not normalize_date else idx.tz_localize(None)
    if normalize_date:
        idx = idx.normalize()
    out.index = idx
    out = out[~out.index.duplicated(keep="last")].sort_index()

    flat_body_ratio = float((out["Open"] == out["Close"]).mean())
    if is_forex or flat_body_ratio > 0.4:
        out["Open"] = out["Close"].shift(1).fillna(out["Open"])
        out["High"] = out[["High", "Open", "Close"]].max(axis=1)
        out["Low"] = out[["Low", "Open", "Close"]].min(axis=1)

    return out


def current_ftmo_date():
    """Aktuální obchodní datum na serveru FTMO / OANDA (přelom dne v 17:00 America/New_York = 00:00 FTMO)."""
    ny_now = pd.Timestamp(datetime.now(timezone.utc)).tz_convert("America/New_York")
    return (ny_now + pd.Timedelta(hours=7)).date()


def _is_last_candle_open(df: pd.DataFrame, timeframe: str, ny_close: bool = True) -> bool:
    """Zjistí, zda je poslední svíčka v DataFramu stále rozpracovaná (nedokončená), nebo už plně uzavřená."""
    if df is None or df.empty:
        return True
    now_utc = pd.Timestamp(datetime.now(timezone.utc))
    last_ts = pd.Timestamp(df.index[-1])
    if timeframe == "1D":
        ref_today = current_ftmo_date() if ny_close else now_utc.date()
        return last_ts.date() >= ref_today
    last_utc = last_ts.tz_localize("UTC") if last_ts.tz is None else last_ts.tz_convert("UTC")
    if ny_close:
        now_bucket = (now_utc.tz_convert("America/New_York") + pd.Timedelta(hours=7)).tz_localize(None).floor("4h")
        last_bucket = (last_utc.tz_convert("America/New_York") + pd.Timedelta(hours=7)).tz_localize(None).floor("4h")
        return last_bucket >= now_bucket
    return last_utc.tz_localize(None).floor("4h") >= now_utc.tz_localize(None).floor("4h")


def resample_ohlcv_1d(df_1h: pd.DataFrame, ny_close: bool = True) -> pd.DataFrame:
    """
    Složí 1H svíčky (UTC) do 1D denních svíček.
    ny_close=True (výchozí pro FX, Zlato, US100): zarovná 1D svíčky přesně podle
    FTMO MT5 / OANDA New York Close (17:00 America/New_York = 00:00 FTMO Server time,
    tj. GMT+2 v zimě / GMT+3 v létě -> 23:00 CET/CEST, 5 plných 24h svíček Po–Pá vč. nedělního openu).
    """
    if df_1h is None or df_1h.empty:
        return pd.DataFrame()
    agg = {"Open": "first", "High": "max", "Low": "min", "Close": "last"}
    if "Volume" in df_1h.columns:
        agg["Volume"] = "sum"
    if not ny_close:
        return df_1h.resample("1D").agg(agg).dropna(subset=["Open", "High", "Low", "Close"])

    tmp = df_1h.copy()
    utc_idx = pd.to_datetime(tmp.index)
    if utc_idx.tz is None:
        utc_idx = utc_idx.tz_localize("UTC")
    else:
        utc_idx = utc_idx.tz_convert("UTC")
    ny_idx = utc_idx.tz_convert("America/New_York")
    # 17:00 NY Close + 7h = 00:00 FTMO Server datum (automaticky řeší letní/zimní čas!)
    ftmo_date = (ny_idx + pd.Timedelta(hours=7)).tz_localize(None).floor("1D")
    tmp["_bucket"] = ftmo_date
    grouped = tmp.groupby("_bucket", sort=True).agg(agg).dropna(subset=["Open", "High", "Low", "Close"])
    grouped = grouped[grouped.index.day_of_week < 5]
    grouped.index.name = None
    return grouped.sort_index()


def resample_ohlcv_4h(df_1h: pd.DataFrame, ny_close: bool = True) -> pd.DataFrame:
    """
    Složí 1H svíčky (UTC) do 4H svíček.
    ny_close=True (výchozí pro FX, Zlato, US100): zarovná 4H svíčky přesně podle
    FTMO MT5 / OANDA New York Close (GMT+2 v zimě / GMT+3 v létě -> vždy 23, 03, 07, 11, 15, 19 CET/CEST).
    """
    if df_1h is None or df_1h.empty:
        return pd.DataFrame()
    agg = {"Open": "first", "High": "max", "Low": "min", "Close": "last"}
    if "Volume" in df_1h.columns:
        agg["Volume"] = "sum"
    if not ny_close:
        return df_1h.resample("4h").agg(agg).dropna(subset=["Open", "High", "Low", "Close"])

    tmp = df_1h.copy()
    utc_idx = pd.to_datetime(tmp.index)
    if utc_idx.tz is None:
        utc_idx = utc_idx.tz_localize("UTC")
    else:
        utc_idx = utc_idx.tz_convert("UTC")
    ny_idx = utc_idx.tz_convert("America/New_York")
    # 17:00 NY Close + 7h = 00:00 FTMO Server time (automaticky řeší letní/zimní čas!)
    ftmo_bucket = (ny_idx + pd.Timedelta(hours=7)).tz_localize(None).floor("4h")
    tmp["_bucket"] = ftmo_bucket
    tmp["_utc_ts"] = utc_idx.tz_localize(None)
    agg_with_ts = {**agg, "_utc_ts": "first"}
    grouped = tmp.groupby("_bucket", sort=True).agg(agg_with_ts)
    grouped = grouped.dropna(subset=["Open", "High", "Low", "Close"])
    grouped.index = pd.DatetimeIndex(grouped.pop("_utc_ts"))
    return grouped.sort_index()


def fetch_dukascopy_ohlcv(
    duka_sym: str,
    unit: str,
    days: float,
    drop_weekend: bool = False,
    max_attempts: int = 3,
) -> pd.DataFrame:
    now_utc = datetime.now(timezone.utc)
    start_utc = now_utc - timedelta(days=days)
    if unit == "1d":
        t_unit, interval = duka.TimeUnit.DAY, 1
    elif unit == "5m":
        t_unit, interval = duka.TimeUnit.MINUTE, 5
    else:
        t_unit, interval = duka.TimeUnit.HOUR, 1
    candles = None
    last_err = None
    for attempt in range(max(1, max_attempts)):
        try:
            candles = duka.fetch_candles(
                instrument=duka_sym,
                interval=interval,
                time_unit=t_unit,
                offer_side=duka.OfferSide.BID,
                start=start_utc,
                end=now_utc,
            )
            break
        except Exception as e:
            last_err = e
            if attempt < max_attempts - 1:
                time.sleep(1.5 * (attempt + 1))
    if candles is None:
        if last_err is not None:
            raise last_err
        return pd.DataFrame()
    raw = duka.to_dataframe(candles)
    if raw is None or raw.empty:
        return pd.DataFrame()
    df = raw.rename(columns={
        "open": "Open",
        "high": "High",
        "low": "Low",
        "close": "Close",
        "volume": "Volume",
    })
    cols = [c for c in ["Open", "High", "Low", "Close", "Volume"] if c in df.columns]
    df = df[cols].dropna(subset=["Open", "High", "Low", "Close"]).copy()
    idx = pd.to_datetime(df.index)
    if idx.tz is not None:
        idx = idx.tz_convert("UTC").tz_localize(None)
    if unit == "1d":
        idx = idx.normalize()
    df.index = idx
    df = df[~df.index.duplicated(keep="last")].sort_index()
    if drop_weekend and unit == "1d":
        df = df[df.index.day_of_week < 5]
    return df


DUKA_1H_HISTORY_DAYS = 650  # ~465 obchodních dnů (>2.3× EMA200 a >3.5× 180d S&D okno, 1 společné stažení pro 1D i 4H)
DUKA_5M_LIVE_DAYS = 0.35    # ~8.4 h 5m svíček pro živou aktualizaci ceny, R, aktivací a SL/TP každých 5 minut


def _stitch_1h_with_live_5m(df_h: pd.DataFrame, df_5m: pd.DataFrame) -> pd.DataFrame:
    """Doplní za poslední uzavřenou 1H svíčku živý 5m vývoj aktuální hodiny (bez zásahu do uzavřených 4H/1D signálů)."""
    if df_h is None or df_h.empty or df_5m is None or df_5m.empty:
        return df_h
    curr_hour_utc = pd.Timestamp(datetime.now(timezone.utc)).tz_localize(None).floor("1h")
    df_h_closed = df_h[df_h.index < curr_hour_utc]
    if df_h_closed.empty:
        return df_h
    tail_start = df_h_closed.index[-1] + pd.Timedelta(hours=1)
    tail_5m = df_5m[df_5m.index >= tail_start]
    if tail_5m.empty:
        return df_h
    agg: dict[str, str] = {"Open": "first", "High": "max", "Low": "min", "Close": "last"}
    if "Volume" in tail_5m.columns and "Volume" in df_h_closed.columns:
        agg["Volume"] = "sum"
    tmp = tail_5m.copy()
    tmp["_bucket"] = tmp.index.floor("1h")
    tail_1h = tmp.groupby("_bucket", sort=True).agg(agg).dropna(subset=["Open", "High", "Low", "Close"])
    tail_1h.index.name = None
    if tail_1h.empty:
        return df_h
    merged = pd.concat([df_h_closed, tail_1h])
    return merged[~merged.index.duplicated(keep="last")].sort_index()


def _fetch_dukascopy_1h_shared(symbol: str, duka_sym: str, force_refresh: bool = False) -> pd.DataFrame:
    cache_key = f"duka_1h_shared:{symbol}"
    if force_refresh:
        # Zabránit dvojímu stažení stejného symbolu během jednoho souběžného refresh cyklu (1D + 4H)
        with _CACHE_LOCK:
            entry = _CACHE.get(cache_key)
            if entry is not None and (time.monotonic() - entry[0]) < 5.0:
                return entry[1]

    def _load():
        df_h = fetch_dukascopy_ohlcv(duka_sym, unit="1h", days=DUKA_1H_HISTORY_DAYS, drop_weekend=False)
        if len(df_h) < 200:
            raise RuntimeError(f"Dukascopy vrátilo nedostatek 1H dat pro '{symbol}' ({len(df_h)} svíček).")
        try:
            df_5m = fetch_dukascopy_ohlcv(duka_sym, unit="5m", days=DUKA_5M_LIVE_DAYS, drop_weekend=False, max_attempts=2)
        except Exception:
            df_5m = pd.DataFrame()
        with _CACHE_LOCK:
            _CACHE[f"duka_5m_recent:{symbol}"] = (time.monotonic(), df_5m)
        return _stitch_1h_with_live_5m(df_h, df_5m)

    return cached_call(cache_key, ttl_seconds=240, loader=_load, force_refresh=force_refresh)


def fetch_ticker_5m_recent(symbol: str) -> pd.DataFrame:
    with _CACHE_LOCK:
        entry = _CACHE.get(f"duka_5m_recent:{symbol}")
        if entry is not None and isinstance(entry[1], pd.DataFrame):
            return entry[1]
    return pd.DataFrame()


def fetch_ticker_history(symbol: str, force_refresh: bool = False, allow_yf_fallback: bool = False) -> pd.DataFrame:
    is_forex = symbol.endswith("=X")
    meta = WATCHLIST_BY_YF.get(symbol)
    duka_sym = meta.get("duka") if meta else None

    if duka_sym:
        try:
            df_1h = _fetch_dukascopy_1h_shared(symbol, duka_sym, force_refresh=force_refresh)
            df_d = resample_ohlcv_1d(df_1h, ny_close=(symbol != "BTC-USD"))
            if len(df_d) < 30:
                raise RuntimeError(f"Nedostatek 1D NY-Close svíček pro '{symbol}' ({len(df_d)}).")
            return df_d
        except Exception as e:
            if not allow_yf_fallback:
                raise HTTPException(status_code=502, detail=f"Chyba při stahování Dukascopy dat pro '{symbol}': {e}")

    def _load_yf():
        ticker = yf.Ticker(symbol)
        raw = ticker.history(period="2y")
        df_y = normalize_ohlc_df(raw, is_forex=is_forex, normalize_date=True)
        if df_y.empty:
            raise RuntimeError(f"Žádná 1D data pro '{symbol}'.")
        return df_y

    try:
        return cached_call(f"history_yf:{symbol}", ttl_seconds=600, loader=_load_yf, force_refresh=force_refresh)
    except Exception as e:
        raise HTTPException(status_code=502, detail=f"Chyba při stahování dat pro '{symbol}': {e}")


def fetch_ticker_1h(symbol: str, force_refresh: bool = False, allow_yf_fallback: bool = False) -> pd.DataFrame:
    is_forex = symbol.endswith("=X")
    meta = WATCHLIST_BY_YF.get(symbol)
    duka_sym = meta.get("duka") if meta else None

    if duka_sym:
        try:
            df_1h = _fetch_dukascopy_1h_shared(symbol, duka_sym, force_refresh=force_refresh)
            cutoff = df_1h.index[-1] - pd.Timedelta(days=95)
            df_recent = df_1h[df_1h.index >= cutoff]
            if len(df_recent) < 40:
                raise RuntimeError(f"Dukascopy vrátilo nedostatek 1H dat pro '{symbol}' ({len(df_recent)} svíček).")
            return df_recent
        except Exception:
            if not allow_yf_fallback:
                return pd.DataFrame()

    def _load_yf():
        ticker = yf.Ticker(symbol)
        raw = ticker.history(period="60d", interval="1h")
        df_y = normalize_ohlc_df(raw, is_forex=is_forex, normalize_date=False)
        if df_y.empty:
            raise RuntimeError(f"Žádná 1H data pro '{symbol}'.")
        return df_y

    try:
        return cached_call(f"history_1h_yf:{symbol}", ttl_seconds=300, loader=_load_yf, force_refresh=force_refresh)
    except Exception:
        return pd.DataFrame()


def compute_atr(df: pd.DataFrame, period: int = 14) -> pd.Series:
    h, l, c = df["High"], df["Low"], df["Close"]
    prev_c = c.shift(1)
    tr = pd.concat([(h - l).abs(), (h - prev_c).abs(), (l - prev_c).abs()], axis=1).max(axis=1)
    return tr.ewm(alpha=1.0 / period, adjust=False).mean()


def compute_ema_direction(series: pd.Series, fast: int = 20, slow: int = 50) -> str | None:
    s = series.dropna()
    if len(s) < slow:
        return None
    price = float(s.iloc[-1])
    e_fast = float(s.ewm(span=fast, adjust=False).mean().iloc[-1])
    e_slow = float(s.ewm(span=slow, adjust=False).mean().iloc[-1])
    if price > e_fast and price > e_slow:
        return "up"
    if price < e_fast and price < e_slow:
        return "down"
    return "flat"


def compute_d1_ema_bias(df_daily: pd.DataFrame, span: int = 200, ny_close: bool = True) -> str:
    """
    1D konfirmace (Close vs. EMA `span`) z poslední UZAVŘENÉ denní svíčky.
    Pro FX, Zlato a US100 (ny_close=True) se řídí přesným FTMO / OANDA přelomem dne v 17:00 NY (23:00 CET/CEST).
    Brání intraday přeblikávání trendu během dne, když cena osciluje kolem EMA.
    """
    if df_daily is None or len(df_daily) < 20:
        return "LONG"
    c = df_daily["Close"].dropna()
    if len(c) < 2:
        return "LONG"
    ema_s = c.ewm(span=span, adjust=False).mean()
    ref_today = current_ftmo_date() if ny_close else datetime.now(timezone.utc).date()
    use_idx = -2 if (pd.Timestamp(c.index[-1]).date() >= ref_today and len(c) >= 2) else -1
    return "LONG" if float(c.iloc[use_idx]) >= float(ema_s.iloc[use_idx]) else "SHORT"


def compute_d1_ema200_bias(df_daily: pd.DataFrame, ny_close: bool = True) -> str:
    return compute_d1_ema_bias(df_daily, span=200, ny_close=ny_close)


def compute_d1_ema50_bias(df_daily: pd.DataFrame, ny_close: bool = True) -> str:
    return compute_d1_ema_bias(df_daily, span=50, ny_close=ny_close)


def _is_sd_a_plus(zone: dict | None, d1_ema50_bias: str) -> bool:
    """Vítězná A+ konfluence (backtest 2024–2026): Leg Volume >= 1.2× SMA20 + 1D EMA50 ve směru zóny."""
    if not isinstance(zone, dict):
        return False
    direction = zone.get("direction")
    vol_m = zone.get("leg_vol_mult")
    return bool(
        direction in {"LONG", "SHORT"}
        and direction == d1_ema50_bias
        and vol_m is not None
        and float(vol_m) >= 1.2
    )


def serialize_candles(df: pd.DataFrame, decimals: int, intraday: bool) -> list[dict]:
    if df is None or df.empty:
        return []
    return [
        {
            "time": format_chart_time(idx, intraday=intraday),
            "open": round(float(row["Open"]), decimals),
            "high": round(float(row["High"]), decimals),
            "low": round(float(row["Low"]), decimals),
            "close": round(float(row["Close"]), decimals),
        }
        for idx, row in df.iterrows()
    ]


# ==============================================================================
# 1. SUPPLY & DEMAND (POI) – 1D DAILY S&D, 4H FVG+BOS A US100 VOL 1.2× S&D
# ==============================================================================
def detect_fresh_sd_zones(
    df: pd.DataFrame,
    symbol: str,
    decimals: int,
    timeframe: str,
    sl_buffer: float = 0.0,
    min_vol_mult: float = 0.0,
    d1_bias: str | None = None,
    max_age_days: int | None = None,
    require_fvg: bool = False,
    require_bos: bool = False,
    bos_lookback: int = 10,
    tp_r: float = 2.0,
) -> dict:
    mult, unit = get_pip_multiplier(symbol)
    intraday = timeframe == "4H"
    eff_max_age = max_age_days if max_age_days is not None else (MAX_ZONE_AGE_DAYS_4H if intraday else MAX_ZONE_AGE_DAYS_1D)
    empty_res = {
        "timeframe": timeframe,
        "demand": None,
        "supply": None,
        "rr_long_to_supply": None,
        "rr_short_to_demand": None,
        "nearest_side": None,
        "nearest_dist": None,
        "near_zone": False,
        "d1_bias": d1_bias,
        "default_sl_buffer": sl_buffer,
        "vol_filtered": min_vol_mult > 0,
        "fvg_bos_filtered": bool(require_fvg and require_bos),
        "max_age_days": eff_max_age,
        "all_aligned_zones": [],
        "unit": unit,
    }
    if df is None or len(df) < 30:
        return empty_res

    sub = df.tail(340 if intraday else 300).copy()
    atr_s = compute_atr(sub, 14)
    opens = sub["Open"].to_numpy(dtype=float)
    highs = sub["High"].to_numpy(dtype=float)
    lows = sub["Low"].to_numpy(dtype=float)
    closes = sub["Close"].to_numpy(dtype=float)
    atrs = atr_s.to_numpy(dtype=float)
    vols = sub["Volume"].to_numpy(dtype=float) if "Volume" in sub.columns else np.zeros(len(sub))
    vol_sma = pd.Series(vols).rolling(20, min_periods=10).mean().to_numpy(dtype=float)
    dates = sub.index
    n = len(sub)
    curr_price = float(closes[-1])

    # Zjistit skutečnou poslední UZAVŘENOU svíčku (živá 5m dostavba aktuální svíčky nemění uzavřené ATR ani signály)
    last_is_open = _is_last_candle_open(sub, timeframe=timeframe, ny_close=(symbol != "BTC-USD"))
    last_closed_idx = (n - 2) if last_is_open else (n - 1)
    atr_ref = atrs[last_closed_idx] if (0 <= last_closed_idx < n and math.isfinite(atrs[last_closed_idx]) and atrs[last_closed_idx] > 0) else atrs[-1]
    curr_atr = float(atr_ref) if (math.isfinite(atr_ref) and atr_ref > 0) else 0.0

    bodies = np.abs(closes - opens)
    ranges = np.maximum(highs - lows, 1e-12)
    body_ratios = bodies / ranges

    suffix_min_low = np.minimum.accumulate(lows[::-1])[::-1]
    suffix_max_high = np.maximum.accumulate(highs[::-1])[::-1]

    fresh_demands = []
    fresh_supplies = []

    # Pokud vyžadujeme FVG, potřebujeme po Leg-Out svíčce i uzavřenou potvrzovací svíčku i+1 (bez lookaheadu!)
    last_leg_end = last_closed_idx if require_fvg else (last_closed_idx + 1)
    for i in range(max(15, bos_lookback + 1), last_leg_end):
        age_days = round(max(0.0, float((dates[-1] - dates[i]).total_seconds() / 86400.0)), 1)
        if eff_max_age is not None and age_days > eff_max_age:
            continue

        atr_i = atrs[i - 1]
        if not math.isfinite(atr_i) or atr_i <= 0:
            continue

        if not ((bodies[i] >= 1.35 * atr_i) and (body_ratios[i] >= 0.52)):
            continue

        if min_vol_mult > 0:
            if not (math.isfinite(vol_sma[i - 1]) and vol_sma[i - 1] > 0 and vols[i] >= min_vol_mult * vol_sma[i - 1]):
                continue

        is_bull_legout = closes[i] > opens[i]

        has_bos = bool(
            (closes[i] > float(np.max(highs[i - bos_lookback : i])))
            if is_bull_legout
            else (closes[i] < float(np.min(lows[i - bos_lookback : i])))
        )
        if require_bos and not has_bos:
            continue

        has_fvg = False
        if i + 1 <= last_closed_idx:
            has_fvg = bool((lows[i + 1] > highs[i - 1]) if is_bull_legout else (highs[i + 1] < lows[i - 1]))
        if require_fvg and not has_fvg:
            continue

        base_end = i - 1
        if not ((body_ratios[base_end] <= 0.60) or (bodies[base_end] <= 0.85 * atr_i)):
            continue

        base_start = base_end
        cur_high = float(highs[base_end])
        cur_low = float(lows[base_end])
        for k in range(base_end - 1, max(-1, i - 7), -1):
            if not ((body_ratios[k] <= 0.60) or (bodies[k] <= 0.85 * atr_i)):
                break
            cand_high = max(cur_high, float(highs[k]))
            cand_low = min(cur_low, float(lows[k]))
            if (cand_high - cand_low) > 2.2 * atr_i:
                break
            cur_high, cur_low = cand_high, cand_low
            base_start = k

        base_len = base_end - base_start + 1
        if base_len < 1 or base_len > 6:
            continue

        b_opens = opens[base_start : base_end + 1]
        b_closes = closes[base_start : base_end + 1]
        b_highs = highs[base_start : base_end + 1]
        b_lows = lows[base_start : base_end + 1]

        leg_vol_mult = round(float(vols[i] / vol_sma[i - 1]), 1) if (math.isfinite(vol_sma[i - 1]) and vol_sma[i - 1] > 0) else None
        days_left = round(max(0.0, float(eff_max_age) - age_days), 1) if eff_max_age is not None else None
        expires_at = (dates[i] + pd.Timedelta(days=int(eff_max_age))).strftime("%Y-%m-%d") if eff_max_age is not None else None

        if is_bull_legout:
            proximal = float(max(b_opens.max(), b_closes.max()))
            distal = float(min(b_lows.min(), lows[i]))
            width = proximal - distal
            if width <= 0 or width > 2.8 * atr_i or proximal >= curr_price:
                continue
            if i + 1 < n and suffix_min_low[i + 1] <= proximal:
                continue

            sl_price = distal - sl_buffer * width
            risk = proximal - sl_price
            tp_2r = proximal + float(tp_r) * risk
            dist_raw = curr_price - proximal

            fresh_demands.append({
                "type": "DEMAND",
                "direction": "LONG",
                "with_d1_trend": (d1_bias == "LONG") if d1_bias else True,
                "has_fvg": has_fvg,
                "has_bos": has_bos,
                "entry": round(proximal, decimals),
                "proximal": round(proximal, decimals),
                "distal": round(distal, decimals),
                "sl": round(sl_price, decimals),
                "tp_2r": round(tp_2r, decimals),
                "tp_r": float(tp_r),
                "risk_size": round(risk * mult, 1),
                "width": round(width * mult, 1),
                "distance": round(dist_raw * mult, 1),
                "distance_pct": round((dist_raw / curr_price) * 100.0, 2) if curr_price > 0 else 0.0,
                "distance_atr": round(dist_raw / curr_atr, 2) if curr_atr > 0 else 99.0,
                "bars_ago": int(n - 1 - i),
                "age_days": age_days,
                "days_left": days_left,
                "expires_at": expires_at,
                "base_candles": int(base_len),
                "leg_vol_mult": leg_vol_mult,
                "start_time": format_chart_time(dates[base_start], intraday=intraday),
                "created_at": dates[i].strftime("%Y-%m-%d %H:%M" if intraday else "%Y-%m-%d"),
            })
        else:
            proximal = float(min(b_opens.min(), b_closes.min()))
            distal = float(max(b_highs.max(), highs[i]))
            width = distal - proximal
            if width <= 0 or width > 2.8 * atr_i or proximal <= curr_price:
                continue
            if i + 1 < n and suffix_max_high[i + 1] >= proximal:
                continue

            sl_price = distal + sl_buffer * width
            risk = sl_price - proximal
            tp_2r = proximal - float(tp_r) * risk
            dist_raw = proximal - curr_price

            fresh_supplies.append({
                "type": "SUPPLY",
                "direction": "SHORT",
                "with_d1_trend": (d1_bias == "SHORT") if d1_bias else True,
                "has_fvg": has_fvg,
                "has_bos": has_bos,
                "entry": round(proximal, decimals),
                "proximal": round(proximal, decimals),
                "distal": round(distal, decimals),
                "sl": round(sl_price, decimals),
                "tp_2r": round(tp_2r, decimals),
                "tp_r": float(tp_r),
                "risk_size": round(risk * mult, 1),
                "width": round(width * mult, 1),
                "distance": round(dist_raw * mult, 1),
                "distance_pct": round((dist_raw / curr_price) * 100.0, 2) if curr_price > 0 else 0.0,
                "distance_atr": round(dist_raw / curr_atr, 2) if curr_atr > 0 else 99.0,
                "bars_ago": int(n - 1 - i),
                "age_days": age_days,
                "days_left": days_left,
                "expires_at": expires_at,
                "base_candles": int(base_len),
                "leg_vol_mult": leg_vol_mult,
                "start_time": format_chart_time(dates[base_start], intraday=intraday),
                "created_at": dates[i].strftime("%Y-%m-%d %H:%M" if intraday else "%Y-%m-%d"),
            })

    nearest_demand = min(fresh_demands, key=lambda z: z["distance"]) if fresh_demands else None
    nearest_supply = min(fresh_supplies, key=lambda z: z["distance"]) if fresh_supplies else None

    rr_long, rr_short = None, None
    if nearest_demand and nearest_supply:
        reward = nearest_supply["entry"] - nearest_demand["entry"]
        risk_long = nearest_demand["entry"] - nearest_demand["sl"]
        risk_short = nearest_supply["sl"] - nearest_supply["entry"]
        if reward > 0 and risk_long > 0:
            rr_long = round(reward / risk_long, 2)
        if reward > 0 and risk_short > 0:
            rr_short = round(reward / risk_short, 2)

    if nearest_demand:
        nearest_demand["tp_poi"] = nearest_supply["entry"] if nearest_supply else None
        nearest_demand["rr_to_poi"] = rr_long
    if nearest_supply:
        nearest_supply["tp_poi"] = nearest_demand["entry"] if nearest_demand else None
        nearest_supply["rr_to_poi"] = rr_short

    # Prioritizovat zónu ve směru 1D EMA200 trendu (ověřený filtr!)
    aligned_zone = None
    if d1_bias == "LONG" and nearest_demand:
        aligned_zone = ("DEMAND", nearest_demand)
    elif d1_bias == "SHORT" and nearest_supply:
        aligned_zone = ("SUPPLY", nearest_supply)

    if aligned_zone:
        nearest_side = aligned_zone[0]
        nearest_dist = aligned_zone[1]["distance"]
        nearest_atr_dist = aligned_zone[1]["distance_atr"]
    elif nearest_demand and nearest_supply:
        if nearest_demand["distance"] <= nearest_supply["distance"]:
            nearest_side, nearest_dist, nearest_atr_dist = "DEMAND", nearest_demand["distance"], nearest_demand["distance_atr"]
        else:
            nearest_side, nearest_dist, nearest_atr_dist = "SUPPLY", nearest_supply["distance"], nearest_supply["distance_atr"]
    elif nearest_demand:
        nearest_side, nearest_dist, nearest_atr_dist = "DEMAND", nearest_demand["distance"], nearest_demand["distance_atr"]
    elif nearest_supply:
        nearest_side, nearest_dist, nearest_atr_dist = "SUPPLY", nearest_supply["distance"], nearest_supply["distance_atr"]
    else:
        nearest_side, nearest_dist, nearest_atr_dist = None, None, 99.0

    all_aligned = fresh_demands if d1_bias == "LONG" else (fresh_supplies if d1_bias == "SHORT" else (fresh_demands + fresh_supplies))

    return {
        "timeframe": timeframe,
        "demand": nearest_demand,
        "supply": nearest_supply,
        "all_aligned_zones": all_aligned,
        "rr_long_to_supply": rr_long,
        "rr_short_to_demand": rr_short,
        "nearest_side": nearest_side,
        "nearest_dist": nearest_dist,
        "near_zone": bool(nearest_side and nearest_atr_dist <= 1.2),
        "d1_bias": d1_bias,
        "default_sl_buffer": sl_buffer,
        "vol_filtered": min_vol_mult > 0,
        "fvg_bos_filtered": bool(require_fvg and require_bos),
        "max_age_days": eff_max_age,
        "unit": unit,
    }


# ==============================================================================
# 2. TORITRADES 4H TRENDLINE DETEKTOR (A+ BONUS KONFLUENCE)
# ==============================================================================
def detect_toritrades_4h_trendline(df_4h: pd.DataFrame, symbol: str, decimals: int) -> dict | None:
    if df_4h is None or len(df_4h) < 40:
        return None

    sub = df_4h.tail(220).copy()
    highs = sub["High"].to_numpy(dtype=float)
    lows = sub["Low"].to_numpy(dtype=float)
    closes = sub["Close"].to_numpy(dtype=float)
    dates = sub.index
    atr_s = compute_atr(sub, 14)
    atr = float(atr_s.iloc[-1])
    if not math.isfinite(atr) or atr <= 0:
        return None

    mult, unit = get_pip_multiplier(symbol)
    n = len(sub)
    curr_close = float(closes[-1])
    prev_close = float(closes[-2]) if n >= 2 else curr_close

    pivot_highs = [i for i in range(3, n - 3) if highs[i] >= highs[i - 3 : i + 4].max()]
    pivot_lows = [i for i in range(3, n - 3) if lows[i] <= lows[i - 3 : i + 4].min()]

    def find_best_line(pivots: list[int], prices: np.ndarray, is_support: bool):
        best = None
        tol = 0.28 * atr
        recent = pivots[-14:]
        for a_idx in range(len(recent)):
            for b_idx in range(a_idx + 1, len(recent)):
                i1, i2 = recent[a_idx], recent[b_idx]
                if (i2 - i1) < 6 or (n - 1 - i1) < 18:
                    continue
                slope = (prices[i2] - prices[i1]) / (i2 - i1)
                if is_support and slope <= 0:
                    continue
                if not is_support and slope >= 0:
                    continue
                if abs(slope) > 0.45 * atr:
                    continue

                violated = False
                for k in range(i1 + 1, max(i1 + 1, n - 3)):
                    line_val = prices[i1] + slope * (k - i1)
                    if is_support and closes[k] < line_val - 0.35 * atr:
                        violated = True
                        break
                    if not is_support and closes[k] > line_val + 0.35 * atr:
                        violated = True
                        break
                if violated:
                    continue

                taps = []
                for p in recent:
                    if p < i1:
                        continue
                    line_val = prices[i1] + slope * (p - i1)
                    if abs(prices[p] - line_val) <= tol:
                        if not taps or (p - taps[-1]) >= 6:
                            taps.append(p)
                if len(taps) < 3:
                    continue

                line_now = prices[i1] + slope * ((n - 1) - i1)
                line_prev = prices[i1] + slope * ((n - 2) - i1)
                dist_raw = abs(curr_close - line_now)

                if is_support:
                    if curr_close < line_now and prev_close >= line_prev - 0.1 * atr:
                        status, status_label, bias_dir, priority = "break_down", "Průraz TL ↓", "SHORT", 3
                    elif dist_raw <= 0.65 * atr and curr_close >= line_now:
                        status, status_label, bias_dir, priority = "test_support", "Testuje TL ↑", "LONG", 2
                    elif curr_close < line_now:
                        continue
                    else:
                        status, status_label, bias_dir, priority = "active_support", "Aktivní TL ↑", "LONG", 1
                else:
                    if curr_close > line_now and prev_close <= line_prev + 0.1 * atr:
                        status, status_label, bias_dir, priority = "break_up", "Průraz TL ↑", "LONG", 3
                    elif dist_raw <= 0.65 * atr and curr_close <= line_now:
                        status, status_label, bias_dir, priority = "test_resistance", "Testuje TL ↓", "SHORT", 2
                    elif curr_close > line_now:
                        continue
                    else:
                        status, status_label, bias_dir, priority = "active_resistance", "Aktivní TL ↓", "SHORT", 1

                score = (priority, len(taps), -dist_raw)
                if best is None or score > best["score"]:
                    line_points = [
                        {
                            "time": format_chart_time(dates[k], intraday=True),
                            "value": round(float(prices[i1] + slope * (k - i1)), decimals),
                        }
                        for k in range(i1, n)
                    ]
                    tap_times = [format_chart_time(dates[p], intraday=True) for p in taps]
                    best = {
                        "score": score,
                        "kind": "support" if is_support else "resistance",
                        "bias_dir": bias_dir,
                        "taps": len(taps),
                        "span_bars": int(n - 1 - i1),
                        "line_price": round(float(line_now), decimals),
                        "distance": round(float(dist_raw * mult), 1),
                        "unit": unit,
                        "status": status,
                        "status_label": status_label,
                        "line_points": line_points,
                        "tap_times": tap_times,
                    }
        return best

    sup = find_best_line(pivot_lows, lows, is_support=True)
    res = find_best_line(pivot_highs, highs, is_support=False)
    candidates = [x for x in (sup, res) if x is not None]
    if not candidates:
        return None
    best = max(candidates, key=lambda x: x["score"])
    best.pop("score", None)
    return best


# ==============================================================================
# 3. LIKVIDITA: PDH / PDL / PWH / PWL (+ PMH / PML JEN PRO TOFÍK)
# ==============================================================================
def compute_liquidity_levels(df: pd.DataFrame, symbol: str, decimals: int, include_monthly: bool = False) -> dict | None:
    if df is None or len(df) < 3:
        return None

    last_date = df.index[-1]
    curr_close = float(df["Close"].iloc[-1])
    curr_high = float(df["High"].iloc[-1])
    curr_low = float(df["Low"].iloc[-1])
    mult, unit = get_pip_multiplier(symbol)

    pdh = float(df["High"].iloc[-2])
    pdl = float(df["Low"].iloc[-2])

    curr_monday = last_date - pd.Timedelta(days=int(last_date.day_of_week))
    prev_monday = curr_monday - pd.Timedelta(days=7)
    prev_week = df[(df.index >= prev_monday) & (df.index < curr_monday)]
    if prev_week.empty:
        prev_week = df[df.index < curr_monday].tail(5)

    pwh = float(prev_week["High"].max()) if not prev_week.empty else None
    pwl = float(prev_week["Low"].min()) if not prev_week.empty else None

    pmh, pml = None, None
    if include_monthly:
        curr_month_start = last_date.replace(day=1)
        prev_month_end = curr_month_start - pd.Timedelta(days=1)
        prev_month_start = prev_month_end.replace(day=1)
        prev_month = df[(df.index >= prev_month_start) & (df.index < curr_month_start)]
        if not prev_month.empty:
            pmh = float(prev_month["High"].max())
            pml = float(prev_month["Low"].min())

    def level_entry(name: str, val: float | None, is_high: bool):
        if val is None or not math.isfinite(val):
            return None
        dist_raw = curr_close - val
        dist = round(dist_raw * mult, 1)
        swept = (curr_high > val) if is_high else (curr_low < val)
        broken = (curr_close > val) if is_high else (curr_close < val)
        return {
            "name": name,
            "price": round(val, decimals),
            "distance": dist,
            "abs_distance": round(abs(dist_raw) * mult, 1),
            "swept": swept,
            "broken": broken,
        }

    levels = {
        "pdh": level_entry("PDH", pdh, True),
        "pdl": level_entry("PDL", pdl, False),
        "pwh": level_entry("PWH", pwh, True),
        "pwl": level_entry("PWL", pwl, False),
        "pmh": level_entry("PMH", pmh, True) if include_monthly else None,
        "pml": level_entry("PML", pml, False) if include_monthly else None,
        "include_monthly": include_monthly,
        "current_price": round(curr_close, decimals),
        "decimals": decimals,
        "unit": unit,
    }

    tags = []
    if include_monthly:
        if levels["pmh"] and levels["pmh"]["swept"]:
            tags.append("Nad PMH ↑" if levels["pmh"]["broken"] else "Výběr PMH")
        elif levels["pml"] and levels["pml"]["swept"]:
            tags.append("Pod PML ↓" if levels["pml"]["broken"] else "Výběr PML")
    if levels["pwh"] and levels["pwh"]["swept"]:
        tags.append("Nad PWH ↑" if levels["pwh"]["broken"] else "Výběr PWH")
    elif levels["pwl"] and levels["pwl"]["swept"]:
        tags.append("Pod PWL ↓" if levels["pwl"]["broken"] else "Výběr PWL")
    if levels["pdh"] and levels["pdh"]["swept"]:
        tags.append("Nad PDH ↑" if levels["pdh"]["broken"] else "Výběr PDH")
    elif levels["pdl"] and levels["pdl"]["swept"]:
        tags.append("Pod PDL ↓" if levels["pdl"]["broken"] else "Výběr PDL")

    levels["sweep_tags"] = tags[:2]
    return levels


# ==============================================================================
# 4. XAUUSD SPOT 4H DONCHIAN 30/15 TRAILING + 1D EMA200 (P4 VÍTĚZNÝ MOTOR ZLATA)
# ==============================================================================
def detect_donchian_setup(
    df_4h: pd.DataFrame,
    df_daily: pd.DataFrame,
    d1_bias: str,
    decimals: int,
    entry_lb: int = 30,
    exit_lb: int = 15,
    atr_sl_mult: float = 2.0,
) -> dict | None:
    """
    1H-verifikovaná trend-following strategie pro Spot XAUUSD (+54.2R / 3Y, PF 3.39, DD 4.0R):
    - Vstup: uzavřená 4H NY-Close svíčka zavře nad 30-bar High (při 1D > EMA200) nebo pod 30-bar Low (při 1D < EMA200)
    - Počáteční SL: 2.0× 4H ATR
    - Výstup: 15-bar Donchian Trailing Stop (posouvá se po každé uzavřené 4H svíčce, bez pevného TP stropu)
    """
    if df_4h is None or len(df_4h) < entry_lb + 20 or df_daily is None or len(df_daily) < 25:
        return None

    sub = df_4h.tail(360).copy()
    opens = sub["Open"].to_numpy(dtype=float)
    highs = sub["High"].to_numpy(dtype=float)
    lows = sub["Low"].to_numpy(dtype=float)
    closes = sub["Close"].to_numpy(dtype=float)
    atrs = compute_atr(sub, 14).to_numpy(dtype=float)
    dates = sub.index
    n = len(sub)

    c1d = df_daily["Close"]
    e200_1d = c1d.ewm(span=200, adjust=False).mean()
    dates_utc = pd.to_datetime(dates)
    if dates_utc.tz is None:
        dates_utc = dates_utc.tz_localize("UTC")
    else:
        dates_utc = dates_utc.tz_convert("UTC")
    ftmo_dates_4h = (dates_utc.tz_convert("America/New_York") + pd.Timedelta(hours=7)).tz_localize(None).floor("1D")
    d1_bull_series = (c1d >= e200_1d).shift(1).reindex(ftmo_dates_4h, method="ffill").to_numpy()

    # Rekonstrukce aktuálního stavu (zda jsme už uvnitř aktivního Donchian trendu nebo čekáme na nový průraz)
    active = None
    last_is_open = _is_last_candle_open(sub, timeframe="4H", ny_close=True)
    last_closed_idx = (n - 2) if last_is_open else (n - 1)
    for t in range(entry_lb + 2, n):
        # Na každé svíčce t zkontrolovat trailing stop z předchozích uzavřených svíček
        if active is not None:
            if active["direction"] == "LONG":
                if lows[t] <= active["stop"]:
                    active = None
                elif t <= last_closed_idx:
                    new_s = float(np.min(lows[t - exit_lb + 1 : t + 1]))
                    active["stop"] = max(active["stop"], new_s)
            else:
                if highs[t] >= active["stop"]:
                    active = None
                elif t <= last_closed_idx:
                    new_s = float(np.max(highs[t - exit_lb + 1 : t + 1]))
                    active["stop"] = min(active["stop"], new_s)

        if active is None and t >= entry_lb + 3:
            ap = float(atrs[t - 1])
            if not (math.isfinite(ap) and ap > 0):
                continue
            hi_lb = float(np.max(highs[t - 1 - entry_lb : t - 1]))
            lo_lb = float(np.min(lows[t - 1 - entry_lb : t - 1]))
            is_d1_bull = bool(d1_bull_series[t]) if pd.notna(d1_bull_series[t]) else (d1_bias == "LONG")

            if is_d1_bull and closes[t - 1] > hi_lb:
                entry = float(opens[t])
                risk = atr_sl_mult * ap
                stop = entry - risk
                if lows[t] > stop:
                    active = {
                        "direction": "LONG",
                        "entry": entry,
                        "init_sl": stop,
                        "stop": stop,
                        "risk": risk,
                        "entry_idx": t,
                        "breakout_at": dates[t - 1].strftime("%Y-%m-%d %H:%M"),
                        "created_at": dates[t].strftime("%Y-%m-%d %H:%M"),
                        "entry_time": format_chart_time(dates[t], intraday=True),
                    }
                    if t <= last_closed_idx:
                        active["stop"] = max(active["stop"], float(np.min(lows[t - exit_lb + 1 : t + 1])))
            elif (not is_d1_bull) and closes[t - 1] < lo_lb:
                entry = float(opens[t])
                risk = atr_sl_mult * ap
                stop = entry + risk
                if highs[t] < stop:
                    active = {
                        "direction": "SHORT",
                        "entry": entry,
                        "init_sl": stop,
                        "stop": stop,
                        "risk": risk,
                        "entry_idx": t,
                        "breakout_at": dates[t - 1].strftime("%Y-%m-%d %H:%M"),
                        "created_at": dates[t].strftime("%Y-%m-%d %H:%M"),
                        "entry_time": format_chart_time(dates[t], intraday=True),
                    }
                    if t <= last_closed_idx:
                        active["stop"] = min(active["stop"], float(np.max(highs[t - exit_lb + 1 : t + 1])))

    # Pokud právě zavřela 4H svíčka n-1 a Dukascopy ještě neposlalo novou rozdělanou svíčku, detekovat průraz hned
    if active is None and (not last_is_open) and last_closed_idx >= entry_lb + 2:
        ap = float(atrs[last_closed_idx])
        if math.isfinite(ap) and ap > 0:
            hi_lb = float(np.max(highs[last_closed_idx - entry_lb : last_closed_idx]))
            lo_lb = float(np.min(lows[last_closed_idx - entry_lb : last_closed_idx]))
            is_d1_bull = d1_bias == "LONG"
            if is_d1_bull and closes[last_closed_idx] > hi_lb:
                entry = float(closes[last_closed_idx])
                risk = atr_sl_mult * ap
                stop = entry - risk
                active = {
                    "direction": "LONG",
                    "entry": entry,
                    "init_sl": stop,
                    "stop": max(stop, float(np.min(lows[last_closed_idx - exit_lb + 1 : last_closed_idx + 1]))),
                    "risk": risk,
                    "entry_idx": last_closed_idx,
                    "breakout_at": dates[last_closed_idx].strftime("%Y-%m-%d %H:%M"),
                    "created_at": dates[last_closed_idx].strftime("%Y-%m-%d %H:%M"),
                    "entry_time": format_chart_time(dates[last_closed_idx], intraday=True),
                }
            elif (not is_d1_bull) and closes[last_closed_idx] < lo_lb:
                entry = float(closes[last_closed_idx])
                risk = atr_sl_mult * ap
                stop = entry + risk
                active = {
                    "direction": "SHORT",
                    "entry": entry,
                    "init_sl": stop,
                    "stop": min(stop, float(np.max(highs[last_closed_idx - exit_lb + 1 : last_closed_idx + 1]))),
                    "risk": risk,
                    "entry_idx": last_closed_idx,
                    "breakout_at": dates[last_closed_idx].strftime("%Y-%m-%d %H:%M"),
                    "created_at": dates[last_closed_idx].strftime("%Y-%m-%d %H:%M"),
                    "entry_time": format_chart_time(dates[last_closed_idx], intraday=True),
                }

    curr_price = float(closes[-1])
    curr_atr = float(atrs[last_closed_idx]) if math.isfinite(atrs[last_closed_idx]) and atrs[last_closed_idx] > 0 else float(atrs[-1])
    dc30_hi_now = float(np.max(highs[last_closed_idx - entry_lb + 1 : last_closed_idx + 1]))
    dc30_lo_now = float(np.min(lows[last_closed_idx - entry_lb + 1 : last_closed_idx + 1]))
    dc15_lo_now = float(np.min(lows[last_closed_idx - exit_lb + 1 : last_closed_idx + 1]))
    dc15_hi_now = float(np.max(highs[last_closed_idx - exit_lb + 1 : last_closed_idx + 1]))

    # Série pro graf (posledních 140 svíček) – řídí se směrem aktivního obchodu, jinak d1_bias
    plot_long = (active["direction"] == "LONG") if active is not None else (d1_bias == "LONG")
    dc30_hi_pts, dc30_lo_pts, dc15_trail_pts = [], [], []
    start_plot = max(entry_lb, n - 140)
    for k in range(start_plot, n):
        ts_k = format_chart_time(dates[k], intraday=True)
        h30 = float(np.max(highs[k - entry_lb : k]))
        l30 = float(np.min(lows[k - entry_lb : k]))
        dc30_hi_pts.append({"time": ts_k, "value": round(h30, decimals)})
        dc30_lo_pts.append({"time": ts_k, "value": round(l30, decimals)})
        t_val = float(np.min(lows[k - exit_lb : k])) if plot_long else float(np.max(highs[k - exit_lb : k]))
        dc15_trail_pts.append({"time": ts_k, "value": round(t_val, decimals)})

    if active is not None:
        is_long = active["direction"] == "LONG"
        open_r = ((curr_price - active["entry"]) / active["risk"]) if is_long else ((active["entry"] - curr_price) / active["risk"])
        dist_to_stop = abs(curr_price - active["stop"])
        return {
            "state": "active_trend",
            "direction": active["direction"],
            "entry": round(active["entry"], decimals),
            "init_sl": round(active["init_sl"], decimals),
            "trailing_sl": round(active["stop"], decimals),
            "risk_size": round(active["risk"], 1),
            "open_r": round(open_r, 2),
            "dist_to_stop": round(dist_to_stop, 1),
            "bars_in_trade": int(n - 1 - active["entry_idx"]),
            "breakout_at": active["breakout_at"],
            "created_at": active["created_at"],
            "entry_time": active["entry_time"],
            "breakout_level": round(dc30_hi_now if is_long else dc30_lo_now, decimals),
            "dc15_level": round(dc15_lo_now if is_long else dc15_hi_now, decimals),
            "atr_4h": round(curr_atr, 2),
            "dc30_hi_line": dc30_hi_pts,
            "dc30_lo_line": dc30_lo_pts,
            "dc15_trail_line": dc15_trail_pts,
            "unit": "b.",
        }

    is_long = d1_bias == "LONG"
    bo_lvl = dc30_hi_now if is_long else dc30_lo_now
    est_risk = atr_sl_mult * curr_atr
    est_sl = (bo_lvl - est_risk) if is_long else (bo_lvl + est_risk)
    dist_bo = abs(bo_lvl - curr_price)
    return {
        "state": "waiting_breakout",
        "direction": d1_bias,
        "entry": round(bo_lvl, decimals),
        "init_sl": round(est_sl, decimals),
        "trailing_sl": round(dc15_lo_now if is_long else dc15_hi_now, decimals),
        "risk_size": round(est_risk, 1),
        "open_r": 0.0,
        "dist_to_breakout": round(dist_bo, 1),
        "dist_atr": round(dist_bo / curr_atr, 2) if curr_atr > 0 else 99.0,
        "created_at": dates[last_closed_idx].strftime("%Y-%m-%d %H:%M"),
        "breakout_level": round(bo_lvl, decimals),
        "dc15_level": round(dc15_lo_now if is_long else dc15_hi_now, decimals),
        "atr_4h": round(curr_atr, 2),
        "dc30_hi_line": dc30_hi_pts,
        "dc30_lo_line": dc30_lo_pts,
        "dc15_trail_line": dc15_trail_pts,
        "unit": "b.",
    }


# ==============================================================================
# 4B. BTCUSD SPOT 4H BB/KC VOLATILITY SQUEEZE + 3×ATR CHANDELIER TRAILING + 1D EMA200
# ==============================================================================
def detect_btc_squeeze_setup(
    df_4h: pd.DataFrame,
    df_daily: pd.DataFrame,
    d1_bias: str,
    decimals: int,
    sl_atr_mult: float = 2.0,
    trail_atr_mult: float = 3.0,
) -> dict | None:
    """
    1H-verifikovaná strategie pro Spot BTCUSD (+28.1R / 3Y, WR 42.3 %, PF 1.74, DD 8.2R, 4H closed-bar trailing):
    - Komprese: Bollinger Bands (20, 2.0) uvnitř Keltnerova kanálu (20, 1.5× ATR20) alespoň v 1 ze 4 předchozích 4H svíček
    - Vstup: uzavřená 4H UTC svíčka zavře nad KC_hi i BB_hi (při 1D > EMA200) nebo pod KC_lo i BB_lo (při 1D < EMA200)
    - Počáteční SL: 2.0× 4H ATR(20)
    - Výstup: 3.0× ATR(20) Chandelier Trailing Stop (posouvá se jednosměrně po každé uzavřené 4H UTC svíčce, bez pevného TP)
    """
    if df_4h is None or len(df_4h) < 55 or df_daily is None or len(df_daily) < 25:
        return None

    sub = df_4h.tail(360).copy()
    opens = sub["Open"].to_numpy(dtype=float)
    highs = sub["High"].to_numpy(dtype=float)
    lows = sub["Low"].to_numpy(dtype=float)
    closes = sub["Close"].to_numpy(dtype=float)
    cs = sub["Close"]
    atrs = compute_atr(sub, 20).to_numpy(dtype=float)
    sma20 = cs.rolling(20).mean().to_numpy(dtype=float)
    std20 = cs.rolling(20).std().to_numpy(dtype=float)
    bb_hi = sma20 + 2.0 * std20
    bb_lo = sma20 - 2.0 * std20
    kc_hi = sma20 + 1.5 * atrs
    kc_lo = sma20 - 1.5 * atrs
    in_sq = (bb_hi < kc_hi) & (bb_lo > kc_lo)
    dates = sub.index
    n = len(sub)

    c1d = df_daily["Close"]
    e200_1d = c1d.ewm(span=200, adjust=False).mean()
    dates_utc = pd.to_datetime(dates)
    if dates_utc.tz is not None:
        dates_utc = dates_utc.tz_convert("UTC").tz_localize(None)
    days_4h = dates_utc.floor("1D")
    d1_bull_series = (c1d >= e200_1d).shift(1).reindex(days_4h, method="ffill").to_numpy()

    active = None
    last_is_open = _is_last_candle_open(sub, timeframe="4H", ny_close=False)
    last_closed_idx = (n - 2) if last_is_open else (n - 1)

    for t in range(30, n):
        if active is not None:
            if active["direction"] == "LONG":
                if lows[t] <= active["stop"]:
                    active = None
                elif t <= last_closed_idx:
                    active["best_px"] = max(active["best_px"], float(highs[t]))
                    active["stop"] = max(active["stop"], active["best_px"] - active["trail_dist"])
            else:
                if highs[t] >= active["stop"]:
                    active = None
                elif t <= last_closed_idx:
                    active["best_px"] = min(active["best_px"], float(lows[t]))
                    active["stop"] = min(active["stop"], active["best_px"] + active["trail_dist"])

        if active is None and t >= 30:
            ap = float(atrs[t - 1])
            if not (math.isfinite(ap) and ap > 0 and math.isfinite(kc_hi[t - 1]) and math.isfinite(bb_hi[t - 1])):
                continue
            if not bool(np.any(in_sq[t - 5 : t - 1])):
                continue
            is_d1_bull = bool(d1_bull_series[t]) if pd.notna(d1_bull_series[t]) else (d1_bias == "LONG")

            if is_d1_bull and closes[t - 1] > kc_hi[t - 1] and closes[t - 1] > bb_hi[t - 1]:
                entry = float(opens[t])
                risk = sl_atr_mult * ap
                trail_dist = trail_atr_mult * ap
                stop = entry - risk
                if lows[t] > stop:
                    best_px = float(highs[t]) if t <= last_closed_idx else entry
                    eff_stop = max(stop, best_px - trail_dist) if t <= last_closed_idx else stop
                    active = {
                        "direction": "LONG",
                        "entry": entry,
                        "init_sl": stop,
                        "stop": eff_stop,
                        "risk": risk,
                        "best_px": best_px,
                        "trail_dist": trail_dist,
                        "entry_idx": t,
                        "breakout_at": dates[t - 1].strftime("%Y-%m-%d %H:%M"),
                        "created_at": dates[t].strftime("%Y-%m-%d %H:%M"),
                        "entry_time": format_chart_time(dates[t], intraday=True),
                    }
            elif (not is_d1_bull) and closes[t - 1] < kc_lo[t - 1] and closes[t - 1] < bb_lo[t - 1]:
                entry = float(opens[t])
                risk = sl_atr_mult * ap
                trail_dist = trail_atr_mult * ap
                stop = entry + risk
                if highs[t] < stop:
                    best_px = float(lows[t]) if t <= last_closed_idx else entry
                    eff_stop = min(stop, best_px + trail_dist) if t <= last_closed_idx else stop
                    active = {
                        "direction": "SHORT",
                        "entry": entry,
                        "init_sl": stop,
                        "stop": eff_stop,
                        "risk": risk,
                        "best_px": best_px,
                        "trail_dist": trail_dist,
                        "entry_idx": t,
                        "breakout_at": dates[t - 1].strftime("%Y-%m-%d %H:%M"),
                        "created_at": dates[t].strftime("%Y-%m-%d %H:%M"),
                        "entry_time": format_chart_time(dates[t], intraday=True),
                    }

    # Čerstvý průraz na právě uzavřené 4H svíčce n-1, pokud Dukascopy ještě neposlalo novou rozpracovanou svíčku
    if active is None and (not last_is_open) and last_closed_idx >= 30:
        ap = float(atrs[last_closed_idx])
        if (
            math.isfinite(ap) and ap > 0
            and math.isfinite(kc_hi[last_closed_idx]) and math.isfinite(bb_hi[last_closed_idx])
            and bool(np.any(in_sq[last_closed_idx - 4 : last_closed_idx]))
        ):
            is_d1_bull = d1_bias == "LONG"
            if is_d1_bull and closes[last_closed_idx] > kc_hi[last_closed_idx] and closes[last_closed_idx] > bb_hi[last_closed_idx]:
                entry = float(closes[last_closed_idx])
                risk = sl_atr_mult * ap
                trail_dist = trail_atr_mult * ap
                stop = entry - risk
                best_px = float(highs[last_closed_idx])
                active = {
                    "direction": "LONG",
                    "entry": entry,
                    "init_sl": stop,
                    "stop": max(stop, best_px - trail_dist),
                    "risk": risk,
                    "best_px": best_px,
                    "trail_dist": trail_dist,
                    "entry_idx": last_closed_idx,
                    "breakout_at": dates[last_closed_idx].strftime("%Y-%m-%d %H:%M"),
                    "created_at": dates[last_closed_idx].strftime("%Y-%m-%d %H:%M"),
                    "entry_time": format_chart_time(dates[last_closed_idx], intraday=True),
                }
            elif (not is_d1_bull) and closes[last_closed_idx] < kc_lo[last_closed_idx] and closes[last_closed_idx] < bb_lo[last_closed_idx]:
                entry = float(closes[last_closed_idx])
                risk = sl_atr_mult * ap
                trail_dist = trail_atr_mult * ap
                stop = entry + risk
                best_px = float(lows[last_closed_idx])
                active = {
                    "direction": "SHORT",
                    "entry": entry,
                    "init_sl": stop,
                    "stop": min(stop, best_px + trail_dist),
                    "risk": risk,
                    "best_px": best_px,
                    "trail_dist": trail_dist,
                    "entry_idx": last_closed_idx,
                    "breakout_at": dates[last_closed_idx].strftime("%Y-%m-%d %H:%M"),
                    "created_at": dates[last_closed_idx].strftime("%Y-%m-%d %H:%M"),
                    "entry_time": format_chart_time(dates[last_closed_idx], intraday=True),
                }

    curr_price = float(closes[-1])
    curr_atr = float(atrs[last_closed_idx]) if math.isfinite(atrs[last_closed_idx]) and atrs[last_closed_idx] > 0 else float(atrs[-1])
    sq_now = bool(in_sq[last_closed_idx])
    sq_recent = bool(np.any(in_sq[max(0, last_closed_idx - 3) : last_closed_idx + 1]))
    bo_hi_now = float(max(kc_hi[last_closed_idx], bb_hi[last_closed_idx]))
    bo_lo_now = float(min(kc_lo[last_closed_idx], bb_lo[last_closed_idx]))

    # Série pro graf (KC horní/dolní + orientační Chandelier 3×ATR)
    plot_long = (active["direction"] == "LONG") if active is not None else (d1_bias == "LONG")
    hi_pts, lo_pts, trail_pts = [], [], []
    start_plot = max(25, n - 140)
    for k in range(start_plot, n):
        if not (math.isfinite(kc_hi[k]) and math.isfinite(kc_lo[k]) and math.isfinite(atrs[k])):
            continue
        ts_k = format_chart_time(dates[k], intraday=True)
        hi_pts.append({"time": ts_k, "value": round(float(max(kc_hi[k], bb_hi[k])), decimals)})
        lo_pts.append({"time": ts_k, "value": round(float(min(kc_lo[k], bb_lo[k])), decimals)})
        t_val = (float(np.max(highs[max(0, k - 14) : k + 1])) - trail_atr_mult * float(atrs[k])) if plot_long else (float(np.min(lows[max(0, k - 14) : k + 1])) + trail_atr_mult * float(atrs[k]))
        trail_pts.append({"time": ts_k, "value": round(t_val, decimals)})

    if active is not None:
        is_long = active["direction"] == "LONG"
        open_r = ((curr_price - active["entry"]) / active["risk"]) if is_long else ((active["entry"] - curr_price) / active["risk"])
        dist_to_stop = abs(curr_price - active["stop"])
        return {
            "state": "active_trend",
            "engine": "btc_squeeze",
            "direction": active["direction"],
            "squeeze_active": sq_recent,
            "entry": round(active["entry"], decimals),
            "init_sl": round(active["init_sl"], decimals),
            "trailing_sl": round(active["stop"], decimals),
            "risk_size": round(active["risk"], 1),
            "open_r": round(open_r, 2),
            "dist_to_stop": round(dist_to_stop, 1),
            "bars_in_trade": int(n - 1 - active["entry_idx"]),
            "breakout_at": active["breakout_at"],
            "created_at": active["created_at"],
            "entry_time": active["entry_time"],
            "breakout_level": round(bo_hi_now if is_long else bo_lo_now, decimals),
            "atr_4h": round(curr_atr, 2),
            "dc30_hi_line": hi_pts,
            "dc30_lo_line": lo_pts,
            "dc15_trail_line": trail_pts,
            "unit": "b.",
        }

    is_long = d1_bias == "LONG"
    bo_lvl = bo_hi_now if is_long else bo_lo_now
    est_risk = sl_atr_mult * curr_atr
    est_sl = (bo_lvl - est_risk) if is_long else (bo_lvl + est_risk)
    dist_bo = abs(bo_lvl - curr_price)
    return {
        "state": "waiting_breakout",
        "engine": "btc_squeeze",
        "direction": d1_bias,
        "squeeze_active": sq_recent,
        "squeeze_now": sq_now,
        "entry": round(bo_lvl, decimals),
        "init_sl": round(est_sl, decimals),
        "trailing_sl": round(est_sl, decimals),
        "risk_size": round(est_risk, 1),
        "open_r": 0.0,
        "dist_to_breakout": round(dist_bo, 1),
        "dist_atr": round(dist_bo / curr_atr, 2) if curr_atr > 0 else 99.0,
        "created_at": dates[last_closed_idx].strftime("%Y-%m-%d %H:%M"),
        "breakout_level": round(bo_lvl, decimals),
        "atr_4h": round(curr_atr, 2),
        "dc30_hi_line": hi_pts,
        "dc30_lo_line": lo_pts,
        "dc15_trail_line": trail_pts,
        "unit": "b.",
    }


# ==============================================================================
# 5. TOFÍK STRATEGIE (POUZE BTC, US100/NQ=F, XAU): DXY KOMPAS + 1H/4H ABSORPCE
# ==============================================================================
def fetch_dxy_compass(force_refresh: bool = False) -> dict | None:
    def _load():
        t = yf.Ticker("DX-Y.NYB")
        d1 = normalize_ohlc_df(t.history(period="1y", interval="1d"), is_forex=False, normalize_date=True)
        h1 = normalize_ohlc_df(t.history(period="60d", interval="1h"), is_forex=False, normalize_date=False)
        if d1.empty:
            return None
        c_d1 = d1["Close"]
        price = float(c_d1.iloc[-1])
        prev = float(c_d1.iloc[-2]) if len(c_d1) >= 2 else price
        chg_1d = round(((price / prev) - 1.0) * 100.0, 2) if prev > 0 else 0.0
        d1_dir = compute_ema_direction(c_d1, fast=20, slow=50)
        h4_dir = compute_ema_direction(resample_ohlcv_4h(h1)["Close"], fast=20, slow=50) if not h1.empty else None

        if d1_dir == "up" and h4_dir == "up":
            bias_note = "Silný DXY (tlačí XAU / US100 / BTC spíš dolů)"
        elif d1_dir == "down" and h4_dir == "down":
            bias_note = "Slabý DXY (podporuje růst XAU / US100 / BTC)"
        else:
            bias_note = "Smíšený DXY (sledej reakci na zónách)"

        return {
            "price": round(price, 2),
            "chg_1d": chg_1d,
            "d1_dir": d1_dir,
            "h4_dir": h4_dir,
            "bias_note": bias_note,
        }

    try:
        return cached_call("dxy_compass", ttl_seconds=300, loader=_load, force_refresh=force_refresh)
    except Exception:
        return None


def detect_volume_absorption(df: pd.DataFrame, timeframe: str) -> dict:
    neutral = {
        "timeframe": timeframe,
        "signal": "none",
        "label": "Normální objem",
        "rel_volume": None,
        "detail": "Bez výrazné absorpce na posledních svíčkách.",
        "markers": [],
    }
    if df is None or len(df) < 25 or "Volume" not in df.columns:
        return neutral

    sub = df.tail(120).copy()
    vols = sub["Volume"].to_numpy(dtype=float)
    if float((vols > 0).mean()) < 0.3:
        return {**neutral, "detail": "Zdroj neposílá objem pro tento timeframe."}

    vol_sma = pd.Series(vols).rolling(20, min_periods=10).mean().to_numpy(dtype=float)
    opens = sub["Open"].to_numpy(dtype=float)
    highs = sub["High"].to_numpy(dtype=float)
    lows = sub["Low"].to_numpy(dtype=float)
    closes = sub["Close"].to_numpy(dtype=float)
    dates = sub.index

    latest_rel_vol = round(float(vols[-1] / vol_sma[-1]), 2) if (vol_sma[-1] > 0 and math.isfinite(vol_sma[-1])) else None
    intraday = timeframe in {"1H", "4H"}

    markers = []
    latest_recent_signal = None
    for idx in range(20, len(sub)):
        avg_v = vol_sma[idx]
        if not math.isfinite(avg_v) or avg_v <= 0:
            continue
        rel_v = float(vols[idx] / avg_v)
        if rel_v < 1.45:
            continue
        rng = float(highs[idx] - lows[idx])
        if rng <= 0:
            continue
        body = abs(float(closes[idx] - opens[idx]))
        body_ratio = body / rng
        upper_wick = (float(highs[idx]) - max(float(opens[idx]), float(closes[idx]))) / rng
        lower_wick = (min(float(opens[idx]), float(closes[idx])) - float(lows[idx])) / rng
        close_pos = (float(closes[idx]) - float(lows[idx])) / rng
        ts_str = dates[idx].strftime("%d.%m. %H:%M")

        sig = None
        if (upper_wick >= 0.42 and close_pos <= 0.55) or (body_ratio <= 0.28 and upper_wick > lower_wick):
            sig = "distribution"
        elif (lower_wick >= 0.42 and close_pos >= 0.45) or (body_ratio <= 0.28 and lower_wick > upper_wick):
            sig = "accumulation"

        if sig:
            markers.append({
                "time": format_chart_time(dates[idx], intraday=intraday),
                "signal": sig,
                "rel_volume": round(rel_v, 1),
            })
            if idx >= len(sub) - 3:
                latest_recent_signal = (sig, rel_v, ts_str)

    if latest_recent_signal:
        sig, rel_v, ts_str = latest_recent_signal
        if sig == "distribution":
            return {
                "timeframe": timeframe,
                "signal": "distribution",
                "label": "Distribuce (Absorpce nákupů ↓)",
                "rel_volume": round(rel_v, 2),
                "detail": f"{ts_str}: objem {rel_v:.1f}× průměru, prodejci absorbují.",
                "markers": markers[-8:],
            }
        return {
            "timeframe": timeframe,
            "signal": "accumulation",
            "label": "Akumulace (Absorpce prodejů ↑)",
            "rel_volume": round(rel_v, 2),
            "detail": f"{ts_str}: objem {rel_v:.1f}× průměru, kupci absorbují.",
            "markers": markers[-8:],
        }

    return {
        **neutral,
        "rel_volume": latest_rel_vol,
        "detail": f"Poslední svíčka: objem {latest_rel_vol:.1f}× průměru." if latest_rel_vol else neutral["detail"],
        "markers": markers[-8:],
    }


@app.get("/")
def serve_frontend():
    return FileResponse(BASE_DIR / "index.html")


@app.get("/api/analyze/{symbol}")
def analyze_ticker(symbol: str, refresh: bool = Query(False)):
    symbol = symbol.upper().strip()
    meta = WATCHLIST_BY_YF.get(symbol, {"key": symbol, "is_forex": symbol.endswith("=X"), "group": "MOJE", "mode": "fx_p4"})
    key = meta.get("key", symbol)
    is_tofik = meta["group"] == "TOFÍK"
    strategy_mode = meta["mode"]
    is_4h_fb_pair = (strategy_mode == "fx_p4") and (key in FX_4H_FB_PAIRS)

    df_daily = fetch_ticker_history(symbol, force_refresh=refresh)
    if df_daily.empty or df_daily["Close"].dropna().empty:
        raise HTTPException(status_code=404, detail=f"Ticker '{symbol}' nebyl nalezen nebo nemá cenová data.")

    current_price = float(df_daily["Close"].dropna().iloc[-1])
    decimals = get_decimals(symbol, current_price)
    is_ny_close = symbol != "BTC-USD"
    d1_bias = compute_d1_ema200_bias(df_daily, ny_close=is_ny_close)

    df_1h = fetch_ticker_1h(symbol, force_refresh=False)
    df_4h = resample_ohlcv_4h(df_1h, ny_close=is_ny_close) if not df_1h.empty else pd.DataFrame()
    liq = compute_liquidity_levels(df_daily, symbol=symbol, decimals=decimals, include_monthly=is_tofik)

    # Nastavení S&D / Donchian / Squeeze podle ověřené strategie P4 Aktivní 4H + 1D Hybrid
    if strategy_mode == "us100_vol_sd":
        default_sl_buf = 0.20
        vol_mult_4h = 1.2
        req_fvg_4h = False
        req_bos_4h = False
        tp_r_4h = US100_TP_R
        default_tf = "4h"
    elif strategy_mode in {"xau_donchian", "btc_squeeze"}:
        default_sl_buf = 0.0
        vol_mult_4h = 0.0
        req_fvg_4h = False
        req_bos_4h = False
        tp_r_4h = 2.0
        default_tf = "4h"
    elif is_4h_fb_pair:
        default_sl_buf = 0.0
        vol_mult_4h = 0.0
        req_fvg_4h = True
        req_bos_4h = True
        tp_r_4h = 2.0
        default_tf = "4h"
    else:
        default_sl_buf = 0.0
        vol_mult_4h = 0.0
        req_fvg_4h = False
        req_bos_4h = False
        tp_r_4h = 2.0
        default_tf = "1d" if strategy_mode == "fx_p4" else "4h"

    zones_4h = detect_fresh_sd_zones(
        df_4h, symbol=symbol, decimals=decimals, timeframe="4H",
        sl_buffer=default_sl_buf, min_vol_mult=vol_mult_4h, d1_bias=d1_bias,
        max_age_days=MAX_ZONE_AGE_DAYS_4H,
        require_fvg=req_fvg_4h, require_bos=req_bos_4h,
        tp_r=tp_r_4h,
    )
    zones_1d = detect_fresh_sd_zones(
        df_daily, symbol=symbol, decimals=decimals, timeframe="1D",
        sl_buffer=0.20 if strategy_mode == "us100_vol_sd" else 0.0,
        min_vol_mult=0.0, d1_bias=d1_bias,
        max_age_days=MAX_ZONE_AGE_DAYS_1D,
        tp_r=US100_TP_R if strategy_mode == "us100_vol_sd" else 2.0,
    )
    tl_4h = detect_toritrades_4h_trendline(df_4h, symbol=symbol, decimals=decimals)
    d1_ema50_bias = compute_d1_ema50_bias(df_daily, ny_close=is_ny_close)
    primary_zones = zones_4h if default_tf == "4h" else zones_1d
    primary_zone = primary_zones["demand"] if d1_bias == "LONG" else primary_zones["supply"]
    a_plus = _is_sd_a_plus(primary_zone, d1_ema50_bias) if strategy_mode not in {"xau_donchian", "btc_squeeze"} else False

    donchian_4h = (
        detect_donchian_setup(df_4h, df_daily, d1_bias=d1_bias, decimals=decimals, entry_lb=30, exit_lb=15, atr_sl_mult=2.0)
        if strategy_mode == "xau_donchian"
        else (
            detect_btc_squeeze_setup(df_4h, df_daily, d1_bias=d1_bias, decimals=decimals, sl_atr_mult=2.0, trail_atr_mult=3.0)
            if strategy_mode == "btc_squeeze" else None
        )
    )

    tofik_data = None
    if is_tofik:
        tofik_data = {
            "dxy": fetch_dxy_compass(force_refresh=refresh),
            "absorption_4h": detect_volume_absorption(df_4h, "4H"),
            "absorption_1h": detect_volume_absorption(df_1h, "1H"),
            "donchian_4h": donchian_4h,
        }

    candles_4h = serialize_candles(df_4h.tail(220), decimals=decimals, intraday=True) if not df_4h.empty else []
    candles_1d = serialize_candles(df_daily.tail(220), decimals=decimals, intraday=False)

    return {
        "symbol": symbol,
        "key": key,
        "decimals": decimals,
        "is_tofik": is_tofik,
        "is_24_7": symbol == "BTC-USD",
        "strategy_mode": strategy_mode,
        "is_4h_fb_pair": is_4h_fb_pair,
        "default_tf": default_tf,
        "d1_bias": d1_bias,
        "a_plus": a_plus,
        "default_sl_buffer": default_sl_buf,
        "liquidity": liq,
        "strategy_charts": {
            "4h": {"candles": candles_4h, "zones": zones_4h, "trendline": tl_4h, "donchian": donchian_4h},
            "1d": {"candles": candles_1d, "zones": zones_1d, "trendline": None, "donchian": None},
        },
        "tofik": tofik_data,
    }


@app.get("/api/forex/overview")
def get_forex_overview(refresh: bool = Query(False)):
    symbols = sorted(MY_FOREX_PAIRS.keys())

    def _fetch_close(sym: str):
        try:
            df = fetch_ticker_history(sym, force_refresh=refresh)
            if not df.empty and "Close" in df.columns:
                return sym, df["Close"]
        except Exception:
            pass
        return sym, None

    close_map = {}
    with ThreadPoolExecutor(max_workers=3) as ex:
        for sym, s in ex.map(_fetch_close, symbols):
            if s is not None:
                close_map[sym] = s

    if not close_map:
        raise HTTPException(status_code=502, detail="Nepodařilo se načíst forexová data z Dukascopy.")

    raw = pd.DataFrame(close_map)
    pair_cols = [s for s in MY_FOREX_PAIRS.keys() if s in raw.columns]
    strong_correlations: dict[str, list[dict]] = {MY_FOREX_PAIRS[s]: [] for s in pair_cols}

    for i in range(len(pair_cols)):
        for j in range(i + 1, len(pair_cols)):
            s1, s2 = pair_cols[i], pair_cols[j]
            pair_prices = raw[[s1, s2]].dropna()
            pair_ret = pair_prices.pct_change().dropna().tail(90)
            if len(pair_ret) >= 20:
                corr = float(pair_ret[s1].corr(pair_ret[s2]))
                if not math.isnan(corr) and abs(corr) >= 0.75:
                    r_val = round(corr, 2)
                    k1, k2 = MY_FOREX_PAIRS[s1], MY_FOREX_PAIRS[s2]
                    strong_correlations[k1].append({"pair": k2, "corr": r_val})
                    strong_correlations[k2].append({"pair": k1, "corr": r_val})

    for k in strong_correlations:
        strong_correlations[k].sort(key=lambda x: abs(x["corr"]), reverse=True)

    return {"strong_correlations": strong_correlations}


@app.get("/api/forex/calendar")
def get_forex_calendar(refresh: bool = Query(False)):
    cache_key = "forex_calendar"

    def _load():
        url = "https://nfs.faireconomy.media/ff_calendar_thisweek.json"
        req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(req, timeout=8) as resp:
            return json.loads(resp.read().decode("utf-8"))

    def _filter_and_tag(raw_events: list) -> list:
        out = []
        for e in raw_events:
            country = e.get("country", "")
            impact = e.get("impact", "")
            if country not in ALLOWED_CALENDAR_COUNTRIES:
                continue
            if impact not in {"Medium", "High"}:
                continue
            item = dict(e)
            if country == "USD":
                item["affects"] = ["XAU", "US100", "BTC"]
            elif country == "All":
                item["affects"] = ["FX", "XAU", "US100", "BTC"]
            else:
                item["affects"] = []
            out.append(item)
        return out

    try:
        events = cached_call(cache_key, ttl_seconds=1800, loader=_load, force_refresh=refresh)
        return {"events": _filter_and_tag(events), "stale": False}
    except Exception as e:
        stale = get_stale_cache(cache_key)
        if stale is not None:
            return {
                "events": _filter_and_tag(stale),
                "stale": True,
                "error": f"Zobrazena uložená data – nové načtení selhalo: {e}",
            }
        return {"events": [], "stale": False, "error": f"Kalendář se nepodařilo načíst: {e}"}


# ==============================================================================
# 5. AKTIVNÍ LIMITY, DETEKCE NOVÝCH ZÓN & DISCORD / TELEGRAM BOT ALERTY
# ==============================================================================
_ALERTS_LOCK = threading.Lock()
_DISPATCH_LOCK = threading.Lock()


def _dedup_ordered_ids(items: object) -> list[str]:
    if not isinstance(items, list):
        return []
    return list(dict.fromkeys(str(x) for x in items if x))


def _append_notified_id(items: object, zid: str, max_len: int = 500) -> list[str]:
    ordered = [x for x in _dedup_ordered_ids(items) if x != zid]
    ordered.append(zid)
    return ordered[-max_len:]


def _default_alerts_config() -> dict:
    return {
        "enabled": False,
        "interval_minutes": 15,
        "notify_new_zone": True,
        "notify_near_zone": False,
        "near_atr_threshold": 0.8,
        "max_alert_atr": MAX_ALERT_ATR_DISTANCE,
        "notify_activated": True,
        "notify_invalidated": True,
        "notify_expired": True,
        "discord_webhook": "",
        "telegram_bot_token": "",
        "telegram_chat_id": "",
    }


def _default_alerts_state() -> dict:
    return {
        "initialized": False,
        "strategy_version": STRATEGY_VERSION,
        "tracker_schema": 0,
        "known_zones": {},
        "active_trades": {},
        "notified_pending": [],
        "ignored_trade_ids": [],
        "blocked_trade_ids": [],
        "permanently_deleted_zones": [],
        "pair_sl_cooldown_until": {},
        "r_tracker": {
            "FX": 0.0,
            "XAU": 0.0,
            "US": 0.0,
            "recorded_trade_ids": [],
        },
        "pending_digest_events": [],
        "placed_zones": {},
        "near_notified": [],
        "activated_notified": [],
        "invalidated_notified": [],
        "expired_notified": [],
        "pinned_dashboard": {},
        "last_check": None,
        "last_alert": None,
        "last_error": None,
        "history": [],
    }


def load_alerts_config() -> dict:
    cfg = _default_alerts_config()
    with _ALERTS_LOCK:
        if ALERTS_CONFIG_PATH.exists():
            try:
                raw = json.loads(ALERTS_CONFIG_PATH.read_text(encoding="utf-8"))
                if isinstance(raw, dict):
                    for k in cfg:
                        if k in raw and raw[k] is not None:
                            cfg[k] = raw[k]
            except Exception:
                pass
    return cfg


def save_alerts_config(updates: dict) -> dict:
    cfg = _default_alerts_config()
    with _ALERTS_LOCK:
        if ALERTS_CONFIG_PATH.exists():
            try:
                raw = json.loads(ALERTS_CONFIG_PATH.read_text(encoding="utf-8"))
                if isinstance(raw, dict):
                    cfg.update(raw)
            except Exception:
                pass
        for k in cfg:
            if k in updates and updates[k] is not None:
                cfg[k] = updates[k]
        cfg["interval_minutes"] = max(5, min(240, int(cfg.get("interval_minutes", 15))))
        cfg["near_atr_threshold"] = max(0.2, min(2.0, float(cfg.get("near_atr_threshold", 0.8))))
        cfg["max_alert_atr"] = max(0.8, min(10.0, float(cfg.get("max_alert_atr", MAX_ALERT_ATR_DISTANCE))))
        cfg["discord_webhook"] = str(cfg.get("discord_webhook", "")).strip()
        cfg["telegram_bot_token"] = str(cfg.get("telegram_bot_token", "")).strip()
        cfg["telegram_chat_id"] = str(cfg.get("telegram_chat_id", "")).strip()
        ALERTS_CONFIG_PATH.write_text(json.dumps(cfg, ensure_ascii=False, indent=2), encoding="utf-8")
    _WATCHER_WAKE.set()
    return cfg


def _load_state_unlocked() -> dict:
    st = _default_alerts_state()
    if ALERTS_STATE_PATH.exists():
        try:
            raw = json.loads(ALERTS_STATE_PATH.read_text(encoding="utf-8"))
            if isinstance(raw, dict):
                st.update(raw)
        except Exception:
            pass
    return st


def _save_state_unlocked(state: dict) -> None:
    ALERTS_STATE_PATH.write_text(json.dumps(state, ensure_ascii=False, indent=2), encoding="utf-8")


def _prague_now_str(with_year: bool = False) -> str:
    fmt = "%d.%m.%Y %H:%M" if with_year else "%d.%m. %H:%M"
    try:
        prague_ts = pd.Timestamp(datetime.now(timezone.utc)).tz_convert("Europe/Prague")
        return prague_ts.strftime(fmt)
    except Exception:
        return datetime.now().strftime(fmt)


def _http_request_json(
    url: str,
    payload: dict | None,
    method: str = "POST",
    timeout: int = 10,
    max_retries: int = 3,
) -> tuple[bool, str, dict | None, int]:
    body = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {"User-Agent": "LocalMarketToolset/1.0"}
    if body is not None:
        headers["Content-Type"] = "application/json"

    for attempt in range(max_retries):
        req = urllib.request.Request(url, data=body, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                status = int(getattr(resp, "status", 200))
                raw_bytes = resp.read()
                parsed_resp = None
                if raw_bytes:
                    try:
                        decoded = json.loads(raw_bytes.decode("utf-8", errors="ignore"))
                        if isinstance(decoded, dict):
                            parsed_resp = decoded
                    except Exception:
                        parsed_resp = None
                if 200 <= status < 300:
                    return True, "OK", parsed_resp, status
                return False, f"HTTP {status}", parsed_resp, status
        except urllib.error.HTTPError as e:
            parsed_err = None
            try:
                full_err = e.read().decode("utf-8", errors="ignore")
                err_body = full_err[:260]
                decoded_err = json.loads(full_err)
                if isinstance(decoded_err, dict):
                    parsed_err = decoded_err
            except Exception:
                err_body = str(e)
            if e.code == 429 and attempt < max_retries - 1:
                retry_after = 1.5 * (attempt + 1)
                hdr_ra = e.headers.get("Retry-After") if e.headers else None
                if hdr_ra:
                    try:
                        retry_after = float(hdr_ra)
                    except ValueError:
                        pass
                elif parsed_err and parsed_err.get("retry_after") is not None:
                    try:
                        retry_after = float(parsed_err["retry_after"])
                    except Exception:
                        pass
                time.sleep(max(0.5, min(10.0, retry_after)))
                continue
            return False, f"HTTP {e.code}: {err_body}", parsed_err, int(e.code)
        except Exception as e:
            if attempt < max_retries - 1:
                time.sleep(1.0 * (attempt + 1))
                continue
            return False, str(e), None, 0
    return False, "Max retries exceeded", None, 0


def _http_post_json(url: str, payload: dict, timeout: int = 10, max_retries: int = 3) -> tuple[bool, str]:
    ok, msg, _, _ = _http_request_json(url, payload, method="POST", timeout=timeout, max_retries=max_retries)
    return ok, msg


def send_discord_message(webhook_url: str, title: str, lines: list[str], color: int = 0x0EA5E9) -> tuple[bool, str]:
    if not webhook_url:
        return False, "Chybí Discord Webhook URL."
    embed: dict[str, object] = {
        "title": title[:250],
        "color": color,
    }
    if lines:
        embed["description"] = "\n".join(lines)[:4000]
    payload = {
        "username": "Market Toolset Bot",
        "embeds": [embed],
    }
    return _http_post_json(webhook_url, payload)


_TG_MIGRATED_CHATS: dict[str, str] = {}
_TG_MIGRATED_LOCK = threading.Lock()


def _tg_api_call(
    bot_token: str,
    tg_method: str,
    chat_id: str,
    extra_payload: dict,
) -> tuple[bool, str, dict | None, int, str]:
    orig_id = str(chat_id).strip()
    with _TG_MIGRATED_LOCK:
        eff_id = _TG_MIGRATED_CHATS.get(orig_id, orig_id)

    url = f"https://api.telegram.org/bot{bot_token}/{tg_method}"
    payload = {**extra_payload, "chat_id": eff_id}
    ok, err, resp_data, status_code = _http_request_json(url, payload, method="POST")

    # Automatické přesměrování, když Telegram povýšil skupinu na supergroup (migrate_to_chat_id)
    if (not ok) and status_code == 400 and isinstance(resp_data, dict):
        mig_id = (resp_data.get("parameters") or {}).get("migrate_to_chat_id")
        if mig_id is not None and str(mig_id) != eff_id:
            eff_id = str(mig_id)
            with _TG_MIGRATED_LOCK:
                _TG_MIGRATED_CHATS[orig_id] = eff_id
            print(
                f"INFO: Telegram skupina byla povýšena na supergroup – automaticky přesměrováno na chat_id {eff_id} "
                f"(doporučení: aktualizuj TELEGRAM_CHAT_ID v nastavení/Secrets na {eff_id})."
            )
            payload = {**extra_payload, "chat_id": eff_id}
            ok, err, resp_data, status_code = _http_request_json(url, payload, method="POST")

    return ok, err, resp_data, status_code, eff_id


def send_telegram_message(bot_token: str, chat_id: str, html_text: str) -> tuple[bool, str]:
    if not bot_token or not chat_id:
        return False, "Chybí Telegram Bot Token nebo Chat ID."
    ok, msg, _, _, _ = _tg_api_call(
        bot_token,
        "sendMessage",
        chat_id,
        {
            "text": html_text[:4000],
            "parse_mode": "HTML",
            "disable_web_page_preview": True,
        },
    )
    return ok, msg


def dispatch_alert(cfg: dict, kind: str, title: str, plain_lines: list[str], tg_html: str, color: int = 0x0EA5E9) -> dict:
    results = {}
    channels_sent = []
    errors = []

    if cfg.get("discord_webhook"):
        ok, msg = send_discord_message(cfg["discord_webhook"], title, plain_lines, color=color)
        results["discord"] = {"ok": ok, "message": msg}
        if ok:
            channels_sent.append("Discord")
        else:
            errors.append(f"Discord: {msg}")

    if cfg.get("telegram_bot_token") and cfg.get("telegram_chat_id"):
        ok, msg = send_telegram_message(cfg["telegram_bot_token"], cfg["telegram_chat_id"], tg_html)
        results["telegram"] = {"ok": ok, "message": msg}
        if ok:
            channels_sent.append("Telegram")
        else:
            errors.append(f"Telegram: {msg}")

    return {"results": results, "channels": channels_sent, "errors": errors}


def _short_secret_hash(val: str) -> str:
    return hashlib.sha256(val.strip().encode("utf-8")).hexdigest()[:16]


def _discord_webhook_url_with_wait(webhook_url: str) -> str:
    parts = urllib.parse.urlsplit(webhook_url.strip())
    q = dict(urllib.parse.parse_qsl(parts.query, keep_blank_values=True))
    q["wait"] = "true"
    clean_path = parts.path.rstrip("/")
    return urllib.parse.urlunsplit((parts.scheme, parts.netloc, clean_path, urllib.parse.urlencode(q), ""))


def _discord_webhook_edit_url(webhook_url: str, message_id: str) -> str:
    parts = urllib.parse.urlsplit(webhook_url.strip())
    q = dict(urllib.parse.parse_qsl(parts.query, keep_blank_values=True))
    q.pop("wait", None)
    clean_path = f"{parts.path.rstrip('/')}/messages/{urllib.parse.quote(str(message_id).strip())}"
    return urllib.parse.urlunsplit((parts.scheme, parts.netloc, clean_path, urllib.parse.urlencode(q), ""))


def _dir_dot(direction: str | None) -> str:
    return "🟢" if str(direction or "").upper() in {"LONG", "BUY"} else "🔴"


def _estimate_ftmo_lot(
    key: str,
    entry: float | None,
    sl: float | None,
    price_map: dict[str, float] | None = None,
    risk_usd: float = RECOMMENDED_RISK_USD,
) -> tuple[float | None, float | None]:
    """
    Odhad velikosti pozice (v lotech, krok 0.01) pro FTMO při cílovém riziku risk_usd ($50):
      - FX (6 znaků): 1 lot = 100 000 jednotek, převod quote měny do USD z živých kurzů Majorů
      - XAUUSD: 1 lot = 100 oz ($100 za 1.00 bod)
      - US100.CASH / BTCUSD: 1 lot = 1 kontrakt ($1 za 1.00 bod)
    """
    if entry is None or sl is None:
        return None, None
    try:
        e_f = float(entry)
        sl_f = float(sl)
        sl_dist = abs(e_f - sl_f)
    except (TypeError, ValueError):
        return None, None
    if not (math.isfinite(sl_dist) and sl_dist > 0):
        return None, None

    k = str(key or "").upper().strip()
    pm = price_map or {}
    risk_per_lot_usd: float | None = None

    if k == "XAUUSD":
        risk_per_lot_usd = sl_dist * 100.0
    elif k == "US100.CASH" or k.startswith("US100") or k == "BTCUSD":
        risk_per_lot_usd = sl_dist * 1.0
    elif len(k) == 6 and k.isalpha():
        base, quote = k[:3], k[3:]
        quote_to_usd: float | None = None
        if quote == "USD":
            quote_to_usd = 1.0
        elif pm.get(f"USD{quote}") and float(pm[f"USD{quote}"]) > 0:
            quote_to_usd = 1.0 / float(pm[f"USD{quote}"])
        elif pm.get(f"{quote}USD") and float(pm[f"{quote}USD"]) > 0:
            quote_to_usd = float(pm[f"{quote}USD"])
        elif base == "USD" and e_f > 0:
            quote_to_usd = 1.0 / e_f
        if quote_to_usd is not None and math.isfinite(quote_to_usd) and quote_to_usd > 0:
            risk_per_lot_usd = sl_dist * 100_000.0 * quote_to_usd

    if risk_per_lot_usd is None or not (math.isfinite(risk_per_lot_usd) and risk_per_lot_usd > 0):
        return None, None

    raw_lots = float(risk_usd) / risk_per_lot_usd
    est_lots = max(0.01, round(raw_lots, 2))
    actual_risk = round(est_lots * risk_per_lot_usd, 1)
    return est_lots, actual_risk


def _format_lot_lines(item: dict) -> tuple[str | None, str | None]:
    lots = item.get("est_lots")
    if lots is None:
        return None, None
    try:
        lots_f = float(lots)
    except (TypeError, ValueError):
        return None, None
    if not (math.isfinite(lots_f) and lots_f > 0):
        return None, None
    lot_s = f"{lots_f:.2f}"
    actual_r = item.get("est_lot_risk_usd")
    if lots_f <= 0.01 and actual_r is not None and float(actual_r) > float(RECOMMENDED_RISK_USD) * 1.15:
        lbl = f"Lot (min ~${int(round(float(actual_r)))})"
    else:
        lbl = f"Lot (~${int(RECOMMENDED_RISK_USD)})"
    esc = html.escape
    return f"{lbl}: `{lot_s}`", f"{esc(lbl)}: <code>{esc(lot_s)}</code>"


def _format_poi_lines(lim: dict, decimals: int) -> tuple[str, str]:
    """Vrátí (discord_line, tg_html_line) pro protější POI s cenou, nebo ('', '') pokud POI není nebo je 1:2R."""
    rr_val = lim.get("rr_to_poi")
    if rr_val is None:
        return "", ""
    poi_r = float(rr_val)
    if round(poi_r, 1) == 2.0:
        return "", ""
    warn = " ⚠️" if poi_r < 2.0 else ""
    tp_poi = lim.get("tp_poi")
    if tp_poi is not None:
        poi_s = f"{float(tp_poi):.{decimals}f}"
        return (
            f"*POI {poi_r:.1f}R:* `{poi_s}`{warn}",
            f"<i>POI {poi_r:.1f}R:</i> <code>{html.escape(poi_s)}</code>{warn}",
        )
    return f"*POI {poi_r:.1f}R*{warn}", f"<i>POI {poi_r:.1f}R</i>{warn}"


def _parse_utc_ts(val: object) -> pd.Timestamp | None:
    if val is None:
        return None
    s = str(val).strip()
    if not s:
        return None
    try:
        ts = pd.Timestamp(s)
        if ts.tz is not None:
            ts = ts.tz_convert("UTC").tz_localize(None)
        return ts
    except Exception:
        return None


def _is_trailing_mode(mode: str | None) -> bool:
    return str(mode or "") in {"xau_donchian", "btc_squeeze"}


def _trade_tp_r(item: dict) -> float:
    """Vrátí cílové R pro TP (3.0 pro US100.CASH, 2.0 pro FX; případně odvozeno z Entry/SL/TP)."""
    if isinstance(item, dict):
        if item.get("tp_r") is not None:
            try:
                v = float(item["tp_r"])
                if math.isfinite(v) and v > 0:
                    return round(v, 1)
            except (TypeError, ValueError):
                pass
        if item.get("entry") is not None and item.get("sl") is not None and item.get("tp") is not None:
            try:
                r_dist = abs(float(item["entry"]) - float(item["sl"]))
                if r_dist > 0:
                    return round(abs(float(item["tp"]) - float(item["entry"])) / r_dist, 1)
            except (TypeError, ValueError):
                pass
        if item.get("mode") == "us100_vol_sd" or str(item.get("key") or "").upper() == "US100.CASH":
            return float(US100_TP_R)
    return 2.0


def _fmt_r_int_or_dec(val: float) -> str:
    return f"{int(round(val))}" if abs(val - round(val)) < 0.05 else f"{val:.1f}"


def _slot_suffix(has_xau: bool, has_btc: bool) -> str:
    parts = []
    if XAU_SEPARATE_SLOT and has_xau:
        parts.append("XAU")
    if BTC_SEPARATE_SLOT and has_btc:
        parts.append("BTC")
    return (" + " + " + ".join(parts)) if parts else ""


def _active_slot_counts(active_trades_iter) -> tuple[int, bool, bool]:
    """Vrátí (počet aktivních pozic v limitu FX+US, zda běží XAUUSD Donchian, zda běží BTCUSD Squeeze)."""
    items = list(active_trades_iter)
    has_xau = any(t.get("mode") == "xau_donchian" for t in items)
    has_btc = any(t.get("mode") == "btc_squeeze" for t in items)
    sd_cnt = sum(
        1 for t in items
        if not (
            (XAU_SEPARATE_SLOT and t.get("mode") == "xau_donchian")
            or (BTC_SEPARATE_SLOT and t.get("mode") == "btc_squeeze")
        )
    )
    return sd_cnt, has_xau, has_btc


def _zone_conflicts_with_trade(zone: dict, trade: dict) -> bool:
    """
    Pravidlo kolize: Zóna B [Entry..SL] zasahuje do celého obchodního rozsahu [SL..TP] aktivního obchodu A
    na stejném páru. Ne-kolidující zóny daleko za SL se nemažou.
    """
    if not isinstance(zone, dict) or not isinstance(trade, dict):
        return False
    z_key = str(zone.get("key") or "")
    t_key = str(trade.get("key") or "")
    if not z_key or z_key != t_key:
        return False
    if _is_trailing_mode(zone.get("mode")) or _is_trailing_mode(trade.get("mode")):
        return False
    try:
        z_entry = float(zone["entry"])
        z_sl = float(zone["sl"])
        t_sl = float(trade["sl"])
        t_tp = float(trade["tp"]) if trade.get("tp") is not None else float(trade["entry"])
    except (KeyError, TypeError, ValueError):
        return False
    z_lo, z_hi = (z_entry, z_sl) if z_entry <= z_sl else (z_sl, z_entry)
    t_lo, t_hi = (t_sl, t_tp) if t_sl <= t_tp else (t_tp, t_sl)
    return max(z_lo, t_lo) <= min(z_hi, t_hi)


def _is_pair_in_sl_cooldown(
    pair_key: str,
    cooldown_map: dict,
    ref_utc: pd.Timestamp | datetime,
) -> tuple[bool, str | None]:
    if SAME_PAIR_SL_COOLDOWN_HOURS <= 0 or not pair_key or not isinstance(cooldown_map, dict):
        return False, None
    until_s = cooldown_map.get(pair_key)
    until_ts = _parse_utc_ts(until_s)
    if until_ts is None:
        return False, None
    ref_ts = pd.Timestamp(ref_utc)
    if ref_ts.tz is not None:
        ref_ts = ref_ts.tz_convert("UTC").tz_localize(None)
    if ref_ts < until_ts:
        return True, until_ts.strftime("%Y-%m-%d %H:%M:%S")
    return False, None


def _normalize_r_tracker(raw: object) -> dict:
    base = {"FX": 0.0, "XAU": 0.0, "US": 0.0, "BTC": 0.0, "recorded_trade_ids": []}
    if not isinstance(raw, dict):
        return base
    for k in ("FX", "XAU", "US", "BTC"):
        try:
            base[k] = round(float(raw.get(k, 0.0) or 0.0), 2)
        except (TypeError, ValueError):
            base[k] = 0.0
    base["recorded_trade_ids"] = _dedup_ordered_ids(raw.get("recorded_trade_ids", []))[-500:]
    return base


def _r_bucket_for_trade(item: dict) -> str:
    mode = str(item.get("mode") or "")
    key = str(item.get("key") or "").upper()
    if mode == "xau_donchian" or key == "XAUUSD":
        return "XAU"
    if mode == "btc_squeeze" or key == "BTCUSD":
        return "BTC"
    if mode == "us100_vol_sd" or key == "US100.CASH":
        return "US"
    return "FX"


def _record_closed_trade_r(r_tracker: dict, zid: str, item: dict, closed_r: float) -> bool:
    rec = _dedup_ordered_ids(r_tracker.get("recorded_trade_ids", []))
    if zid in rec:
        return False
    bucket = _r_bucket_for_trade(item)
    r_tracker[bucket] = round(float(r_tracker.get(bucket, 0.0) or 0.0) + float(closed_r), 2)
    r_tracker["recorded_trade_ids"] = _append_notified_id(rec, zid, max_len=500)
    return True


def _compute_total_r_summary(r_tracker: dict | None) -> dict:
    rt = _normalize_r_tracker(r_tracker)
    fx = round(BACKTEST_BASE_R["FX"] + rt["FX"], 1)
    xau = round(BACKTEST_BASE_R["XAU"] + rt["XAU"], 1)
    us = round(BACKTEST_BASE_R["US"] + rt["US"], 1)
    btc = round(BACKTEST_BASE_R["BTC"] + rt["BTC"], 1)
    total = round(fx + xau + us + btc, 1)
    return {"total": total, "FX": fx, "XAU": xau, "US": us, "BTC": btc}


def format_pinned_dashboard(limits: list[dict], active_trades: list[dict] | None = None) -> dict:
    esc = html.escape
    ts_short = _prague_now_str(with_year=False)
    now_utc = pd.Timestamp(datetime.now(timezone.utc).replace(tzinfo=None))

    with _ALERTS_LOCK:
        st_tmp = _load_state_unlocked()
        perm_deleted_set = set(_dedup_ordered_ids(st_tmp.get("permanently_deleted_zones", [])))
        raw_cd = st_tmp.get("pair_sl_cooldown_until")
        cooldown_map = dict(raw_cd) if isinstance(raw_cd, dict) else {}
        r_summary = _compute_total_r_summary(st_tmp.get("r_tracker"))
        if active_trades is None:
            raw_at = st_tmp.get("active_trades") or {}
            active_list = list(raw_at.values()) if isinstance(raw_at, dict) else []
        else:
            active_list = [dict(x) for x in active_trades]

    active_list.sort(key=lambda t: str(t.get("opened_at") or ""))
    price_by_key = {str(x.get("key")): float(x["price"]) for x in limits if x.get("key") and x.get("price") is not None}
    xau = next((x for x in limits if x.get("mode") == "xau_donchian"), None)
    btc = next((x for x in limits if x.get("mode") == "btc_squeeze"), None)

    for tr in active_list:
        t_key = str(tr.get("key") or "")
        t_mode = tr.get("mode")
        trail_src = xau if t_mode == "xau_donchian" else (btc if t_mode == "btc_squeeze" else None)
        if _is_trailing_mode(t_mode) and trail_src is not None and trail_src.get("zone_id") == tr.get("zone_id"):
            raw_sl = trail_src.get("trailing_sl") or trail_src.get("sl")
            cur_sl = tr.get("trailing_sl") if tr.get("trailing_sl") is not None else tr.get("sl")
            if raw_sl is not None and cur_sl is not None:
                is_long_x = tr.get("direction") == "LONG"
                best_sl = max(float(cur_sl), float(raw_sl)) if is_long_x else min(float(cur_sl), float(raw_sl))
                tr["sl"] = best_sl
                tr["trailing_sl"] = best_sl
            elif raw_sl is not None:
                tr["sl"] = float(raw_sl)
                tr["trailing_sl"] = float(raw_sl)
            tr["open_r"] = trail_src.get("open_r", tr.get("open_r", 0.0))
        elif t_key in price_by_key and tr.get("entry") is not None and tr.get("sl") is not None:
            cp = price_by_key[t_key]
            entry_f = float(tr["entry"])
            risk_f = abs(entry_f - float(tr["sl"]))
            if risk_f > 0:
                r_live = ((cp - entry_f) / risk_f) if tr.get("direction") == "LONG" else ((entry_f - cp) / risk_f)
                tr["open_r"] = round(r_live, 2)

    sd_active_count, has_xau_active, has_btc_active = _active_slot_counts(active_list)
    at_max = sd_active_count >= MAX_CONCURRENT_POSITIONS
    active_keys = {str(t.get("key") or "") for t in active_list if t.get("key")}

    sd_limits = sorted(
        [
            x for x in limits
            if not _is_trailing_mode(x.get("mode"))
            and x.get("zone_id") not in perm_deleted_set
            and not _is_pair_in_sl_cooldown(str(x.get("key") or ""), cooldown_map, now_utc)[0]
            and not (SAME_PAIR_LOCK and any(_zone_conflicts_with_trade(x, tr) for tr in active_list))
        ],
        key=lambda x: (float(x.get("distance_atr", 99.0)), float(x.get("distance_pct", 99.0))),
    )

    title = "OVERVIEW"
    tg_sections: list[str] = [f"<b>{esc(title)}</b>\nUpdated: <code>{esc(ts_short)}</code>"]
    dc_sections: list[str] = [f"Updated: `{ts_short}`"]

    slot_sfx = _slot_suffix(has_xau_active, has_btc_active)
    act_hdr = f"ACTIVE TRADES ({sd_active_count}/{MAX_CONCURRENT_POSITIONS}{slot_sfx}{' MAX' if at_max else ''}):"
    if not active_list:
        tg_sections.append(f"<b>{esc(act_hdr)}</b>\n<i>None</i>")
        dc_sections.append(f"**{act_hdr}**\n*None*")
    else:
        act_tg_lines = [f"<b>{esc(act_hdr)}</b>"]
        act_dc_lines = [f"**{act_hdr}**"]
        for idx, tr in enumerate(active_list, start=1):
            t_dec = int(tr.get("decimals", 5) or 5)
            t_key = str(tr.get("key") or "")
            is_tr = _is_trailing_mode(tr.get("mode"))
            t_side = str(tr.get("direction") or "") if is_tr else ("BUY" if tr.get("direction") == "LONG" else "SELL")
            t_dot = _dir_dot(tr.get("direction"))
            t_badge = "🟠" if tr.get("mode") == "btc_squeeze" else "🟡"
            t_r = float(tr.get("open_r", 0.0) or 0.0)
            t_entry = f"{float(tr['entry']):.{t_dec}f}"
            t_sl_val = tr.get("trailing_sl") if (is_tr and tr.get("trailing_sl") is not None) else tr.get("sl")
            t_sl = f"{float(t_sl_val):.{t_dec}f}" if t_sl_val is not None else "—"
            prefix = "" if idx == 1 else "\n"
            if is_tr:
                act_tg_lines.append(
                    f"{prefix}<b>{idx}. {t_badge} {t_dot} {esc(t_key)} {esc(t_side)}</b> (<code>{t_r:+.1f}R</code>)\n"
                    f"Entry: <code>{esc(t_entry)}</code>\n"
                    f"Trail SL: <code>{esc(t_sl)}</code>"
                )
                act_dc_lines.append(
                    f"{prefix}**{idx}. {t_badge} {t_dot} {t_key} {t_side}** (`{t_r:+.1f}R`)\n"
                    f"Entry: `{t_entry}`\n"
                    f"Trail SL: `{t_sl}`"
                )
            else:
                t_tp = f"{float(tr['tp']):.{t_dec}f}" if tr.get("tp") is not None else "—"
                act_tg_lines.append(
                    f"{prefix}<b>{idx}. {t_dot} {esc(t_key)} {esc(t_side)}</b> (<code>{t_r:+.1f}R</code>)\n"
                    f"Entry: <code>{esc(t_entry)}</code>\n"
                    f"SL: <code>{esc(t_sl)}</code>\n"
                    f"TP: <code>{esc(t_tp)}</code>"
                )
                act_dc_lines.append(
                    f"{prefix}**{idx}. {t_dot} {t_key} {t_side}** (`{t_r:+.1f}R`)\n"
                    f"Entry: `{t_entry}`\n"
                    f"SL: `{t_sl}`\n"
                    f"TP: `{t_tp}`"
                )
        tg_sections.append("\n".join(act_tg_lines))
        dc_sections.append("\n".join(act_dc_lines))

    if xau is not None and "XAUUSD" not in active_keys:
        x_dec = int(xau.get("decimals", 2) or 2)
        x_dir = str(xau.get("direction", ""))
        x_dot = _dir_dot(x_dir)
        x_entry = f"{float(xau['entry']):.{x_dec}f}"
        x_sl = f"{float(xau['sl']):.{x_dec}f}"
        x_lot_dc, x_lot_tg = _format_lot_lines(xau)
        x_lot_tg_s = f"\n{x_lot_tg}" if x_lot_tg else ""
        x_lot_dc_s = f"\n{x_lot_dc}" if x_lot_dc else ""
        if xau.get("donchian_state") != "active_trend":
            tg_sections.append(
                f"<b>🟡 XAUUSD:</b>\n"
                f"Waiting for 4H Close {x_dot} {esc(x_dir)}\n"
                f"Entry: <code>{esc(x_entry)}</code>\n"
                f"SL: <code>{esc(x_sl)}</code>{x_lot_tg_s}"
            )
            dc_sections.append(
                f"**🟡 XAUUSD:**\n"
                f"Waiting for 4H Close {x_dot} {x_dir}\n"
                f"Entry: `{x_entry}`\n"
                f"SL: `{x_sl}`{x_lot_dc_s}"
            )
        else:
            tg_sections.append("<b>🟡 XAUUSD:</b>\nWaiting for next 4H setup")
            dc_sections.append("**🟡 XAUUSD:**\nWaiting for next 4H setup")

    if btc is not None and "BTCUSD" not in active_keys:
        b_dec = int(btc.get("decimals", 2) or 2)
        b_dir = str(btc.get("direction", ""))
        b_dot = _dir_dot(b_dir)
        b_entry = f"{float(btc['entry']):.{b_dec}f}"
        b_sl = f"{float(btc['sl']):.{b_dec}f}"
        b_lot_dc, b_lot_tg = _format_lot_lines(btc)
        b_lot_tg_s = f"\n{b_lot_tg}" if b_lot_tg else ""
        b_lot_dc_s = f"\n{b_lot_dc}" if b_lot_dc else ""
        if btc.get("donchian_state") != "active_trend":
            sq_lbl = "Squeeze ON · 4H Close" if btc.get("squeeze_active") else "Waiting Squeeze"
            tg_sections.append(
                f"<b>🟠 BTCUSD:</b>\n"
                f"{esc(sq_lbl)} {b_dot} {esc(b_dir)}\n"
                f"Entry: <code>{esc(b_entry)}</code>\n"
                f"SL: <code>{esc(b_sl)}</code>{b_lot_tg_s}"
            )
            dc_sections.append(
                f"**🟠 BTCUSD:**\n"
                f"{sq_lbl} {b_dot} {b_dir}\n"
                f"Entry: `{b_entry}`\n"
                f"SL: `{b_sl}`{b_lot_dc_s}"
            )
        else:
            tg_sections.append("<b>🟠 BTCUSD:</b>\nWaiting for next 4H squeeze")
            dc_sections.append("**🟠 BTCUSD:**\nWaiting for next 4H squeeze")

    pend_hdr = f"PENDING LIMITS{' (MAX 4/4)' if at_max else ''}:"
    tg_body = "\n\n".join(tg_sections) + f"\n\n<b>{esc(pend_hdr)}</b>"
    dc_body = "\n\n".join(dc_sections) + f"\n\n**{pend_hdr}**"

    r_footer_tg = (
        f"\n\n<b>TOTAL R:</b> <code>{r_summary['total']:+.1f}R</code>\n"
        f"<i>FX: {r_summary['FX']:+.1f}R · XAU: {r_summary['XAU']:+.1f}R · US: {r_summary['US']:+.1f}R · BTC: {r_summary['BTC']:+.1f}R</i>"
    )
    r_footer_dc = (
        f"\n\n**TOTAL R:** `{r_summary['total']:+.1f}R`\n"
        f"*FX: {r_summary['FX']:+.1f}R · XAU: {r_summary['XAU']:+.1f}R · US: {r_summary['US']:+.1f}R · BTC: {r_summary['BTC']:+.1f}R*"
    )

    if not sd_limits:
        tg_body += "\n<i>None</i>"
        dc_body += "\n*None*"
    else:
        tg_included = 0
        dc_included = 0
        tg_reserve = len(r_footer_tg) + 40
        dc_reserve = len(r_footer_dc) + 40

        for idx, lim in enumerate(sd_limits, start=1):
            dec = int(lim.get("decimals", 5) or 5)
            side = "BUY" if lim.get("direction") == "LONG" else "SELL"
            dot = _dir_dot(lim.get("direction"))
            key = str(lim.get("key", ""))
            star = " ⭐" if lim.get("a_plus") else ""
            hot = " 🔥" if float(lim.get("distance_atr", 99.0)) <= 0.8 else ""

            entry_s = f"{float(lim['entry']):.{dec}f}"
            sl_s = f"{float(lim['sl']):.{dec}f}"
            tp_s = f"{float(lim['tp']):.{dec}f}" if lim.get("tp") is not None else "—"

            lot_dc_line, lot_tg_line = _format_lot_lines(lim)
            lot_tg = f"\n{lot_tg_line}" if lot_tg_line else ""
            lot_dc = f"\n{lot_dc_line}" if lot_dc_line else ""

            poi_dc_line, poi_tg_line = _format_poi_lines(lim, dec)
            poi_tg = f"\n{poi_tg_line}" if poi_tg_line else ""
            poi_dc = f"\n{poi_dc_line}" if poi_dc_line else ""

            sep = "\n" if idx == 1 else "\n\n"
            item_tg = (
                f"{sep}<b>{idx}. {dot} {esc(key)} {side}{star}{hot}</b>\n"
                f"Entry: <code>{esc(entry_s)}</code>\n"
                f"SL: <code>{esc(sl_s)}</code>\n"
                f"TP: <code>{esc(tp_s)}</code>{lot_tg}{poi_tg}"
            )
            item_dc = (
                f"{sep}**{idx}. {dot} {key} {side}{star}{hot}**\n"
                f"Entry: `{entry_s}`\n"
                f"SL: `{sl_s}`\n"
                f"TP: `{tp_s}`{lot_dc}{poi_dc}"
            )

            if tg_included == idx - 1 and (len(tg_body) + len(item_tg) + tg_reserve) <= 4000:
                tg_body += item_tg
                tg_included += 1

            if dc_included == idx - 1 and (len(dc_body) + len(item_dc) + dc_reserve) <= 3950:
                dc_body += item_dc
                dc_included += 1

        rem_tg = len(sd_limits) - tg_included
        if rem_tg > 0:
            tg_body += f"\n\n<i>… +{rem_tg} more</i>"
        rem_dc = len(sd_limits) - dc_included
        if rem_dc > 0:
            dc_body += f"\n\n*… +{rem_dc} more*"

    tg_body += r_footer_tg
    dc_body += r_footer_dc

    return {
        "title": title,
        "tg_html": tg_body,
        "discord_desc": dc_body,
        "color": 0x0EA5E9,
    }


def sync_pinned_dashboard(cfg: dict, limits: list[dict], active_trades: list[dict] | None = None) -> dict:
    """
    Vytvoří nebo potichu (bez pípání) aktualizuje připnutou zprávu se seřazeným přehledem všech platných P4 setupů
    v Telegramu (automatické pinChatMessage + editMessageText) i Discordu (PATCH webhook zprávy).
    """
    rendered = format_pinned_dashboard(limits, active_trades=active_trades)
    with _ALERTS_LOCK:
        st = _load_state_unlocked()
        pin_state = dict(st.get("pinned_dashboard") or {})

    channels_ok: list[str] = []
    actions: dict[str, str] = {}
    errors: list[str] = []

    # 1. Telegram (sendMessage + pinChatMessage -> tichý editMessageText + auto supergroup migrace)
    tg_token = str(cfg.get("telegram_bot_token") or "").strip()
    tg_chat_id = str(cfg.get("telegram_chat_id") or "").strip()
    if tg_token and tg_chat_id:
        tg_src_hash = _short_secret_hash(tg_chat_id)
        stored_msg_id = pin_state.get("telegram_message_id")
        known_hashes = {
            pin_state.get("telegram_chat_hash"),
            pin_state.get("telegram_source_chat_hash"),
        }
        if tg_src_hash not in known_hashes:
            stored_msg_id = None

        need_create_tg = stored_msg_id is None
        if stored_msg_id is not None:
            ok, err, _, status_code, eff_chat_id = _tg_api_call(
                tg_token,
                "editMessageText",
                tg_chat_id,
                {
                    "message_id": int(stored_msg_id),
                    "text": rendered["tg_html"],
                    "parse_mode": "HTML",
                    "disable_web_page_preview": True,
                },
            )
            err_low = err.lower()
            if ok or (status_code == 400 and "message is not modified" in err_low):
                pin_state["telegram_chat_hash"] = _short_secret_hash(eff_chat_id)
                pin_state["telegram_source_chat_hash"] = tg_src_hash
                channels_ok.append("Telegram")
                actions["telegram"] = "unchanged" if (not ok) else "updated"
                if not pin_state.get("telegram_pinned", False) and not pin_state.get("telegram_pin_forbidden", False):
                    p_ok, p_err, _, _, _ = _tg_api_call(
                        tg_token,
                        "pinChatMessage",
                        eff_chat_id,
                        {"message_id": int(stored_msg_id), "disable_notification": True},
                    )
                    if p_ok or "not_modified" in p_err.lower():
                        pin_state["telegram_pinned"] = True
                    elif "not enough rights" in p_err.lower():
                        pin_state["telegram_pin_forbidden"] = True
            elif status_code == 400 and any(
                tok in err_low for tok in ("message to edit not found", "message_id_invalid", "message can't be edited")
            ):
                need_create_tg = True
            else:
                errors.append(f"Telegram dashboard: {err}")

        if need_create_tg:
            ok, err, resp_data, _, eff_chat_id = _tg_api_call(
                tg_token,
                "sendMessage",
                tg_chat_id,
                {
                    "text": rendered["tg_html"],
                    "parse_mode": "HTML",
                    "disable_web_page_preview": True,
                    "disable_notification": True,
                },
            )
            new_msg_id = ((resp_data or {}).get("result") or {}).get("message_id") if ok else None
            if ok and new_msg_id is not None:
                pin_state["telegram_message_id"] = int(new_msg_id)
                pin_state["telegram_chat_hash"] = _short_secret_hash(eff_chat_id)
                pin_state["telegram_source_chat_hash"] = tg_src_hash
                pin_state["telegram_pin_forbidden"] = False
                p_ok, p_err, _, _, _ = _tg_api_call(
                    tg_token,
                    "pinChatMessage",
                    eff_chat_id,
                    {"message_id": int(new_msg_id), "disable_notification": True},
                )
                pinned_ok = bool(p_ok or "not_modified" in p_err.lower())
                pin_state["telegram_pinned"] = pinned_ok
                if (not pinned_ok) and "not enough rights" in p_err.lower():
                    pin_state["telegram_pin_forbidden"] = True
                channels_ok.append("Telegram")
                actions["telegram"] = "created_and_pinned" if pinned_ok else "created"
            else:
                errors.append(f"Telegram dashboard: {err}")

    # 2. Discord Webhook (POST ?wait=true -> tichý PATCH /messages/{id})
    dc_webhook = str(cfg.get("discord_webhook") or "").strip()
    if dc_webhook:
        wh_hash = _short_secret_hash(dc_webhook)
        stored_dc_id = str(pin_state.get("discord_message_id") or "").strip() or None
        if pin_state.get("discord_webhook_hash") != wh_hash:
            stored_dc_id = None

        dc_payload = {
            "username": "Market Toolset Bot",
            "embeds": [
                {
                    "title": rendered["title"][:250],
                    "description": rendered["discord_desc"][:4000],
                    "color": rendered["color"],
                }
            ],
        }

        need_create_dc = stored_dc_id is None
        if stored_dc_id is not None:
            patch_url = _discord_webhook_edit_url(dc_webhook, stored_dc_id)
            ok, err, _, status_code = _http_request_json(patch_url, dc_payload, method="PATCH")
            if ok:
                channels_ok.append("Discord")
                actions["discord"] = "updated"
            elif status_code == 404 or "10008" in err or "unknown message" in err.lower():
                need_create_dc = True
            else:
                errors.append(f"Discord dashboard: {err}")

        if need_create_dc:
            post_url = _discord_webhook_url_with_wait(dc_webhook)
            ok, err, resp_data, _ = _http_request_json(post_url, dc_payload, method="POST")
            new_dc_id = str((resp_data or {}).get("id") or "").strip() if ok else ""
            if ok and new_dc_id:
                pin_state["discord_message_id"] = new_dc_id
                pin_state["discord_webhook_hash"] = wh_hash
                channels_ok.append("Discord")
                actions["discord"] = "created"
            else:
                errors.append(f"Discord dashboard: {err}")

    if channels_ok:
        pin_state["updated_at"] = _prague_now_str(with_year=True)
        with _ALERTS_LOCK:
            st = _load_state_unlocked()
            st["pinned_dashboard"] = pin_state
            _save_state_unlocked(st)

    return {"channels": channels_ok, "actions": actions, "errors": errors}


def _format_limit_alert_payload(lim: dict, kind: str, placed_count: int = 0) -> tuple[str, list[str], str, int]:
    esc = html.escape
    dec = lim["decimals"]
    entry_s = f"{lim['entry']:.{dec}f}"
    sl_s = f"{lim['sl']:.{dec}f}"
    tp_val = lim.get("tp")
    tp_s = f"{tp_val:.{dec}f}" if tp_val is not None else "—"

    is_long = lim.get("direction") == "LONG"
    side = "BUY" if is_long else "SELL"
    dot = _dir_dot(lim.get("direction"))
    is_trail = _is_trailing_mode(lim.get("mode"))
    star = " ⭐" if (lim.get("a_plus") and not is_trail) else ""
    color = 0x10B981 if is_long else 0xF43F5E
    lot_dc_line, lot_tg_line = _format_lot_lines(lim)
    tp_r_lbl = f"TP (1:{_fmt_r_int_or_dec(_trade_tp_r(lim))}R)"

    if is_trail:
        badge = "🟠" if lim.get("mode") == "btc_squeeze" else "🟡"
        title = f"{badge} {dot} {lim['key']} {lim['direction']}"
        plain_lines = [
            f"Entry: `{entry_s}`",
            f"SL: `{sl_s}`",
        ]
        tg_lines = [
            f"<b>{esc(title)}</b>",
            f"Entry: <code>{esc(entry_s)}</code>",
            f"SL: <code>{esc(sl_s)}</code>",
        ]
        if lot_dc_line:
            plain_lines.append(lot_dc_line)
            tg_lines.append(lot_tg_line)
        return title, plain_lines, "\n".join(tg_lines), color

    poi_dc_line, poi_tg_line = _format_poi_lines(lim, dec)

    if kind == "new":
        title = f"🆕 {dot} {lim['key']} {side}{star}"
        plain_lines = [
            f"Entry: `{entry_s}`",
            f"SL: `{sl_s}`",
            f"{tp_r_lbl}: `{tp_s}`",
        ]
        tg_lines = [
            f"<b>{esc(title)}</b>",
            f"Entry: <code>{esc(entry_s)}</code>",
            f"SL: <code>{esc(sl_s)}</code>",
            f"{esc(tp_r_lbl)}: <code>{esc(tp_s)}</code>",
        ]
        if lot_dc_line:
            plain_lines.append(lot_dc_line)
            tg_lines.append(lot_tg_line)
        if poi_dc_line:
            plain_lines.append(poi_dc_line)
            tg_lines.append(poi_tg_line)
        return title, plain_lines, "\n".join(tg_lines), color

    # kind == "near"
    color = 0xF59E0B
    title = f"🔥 {dot} NEAR LIMIT: {lim['key']} {side}{star}"
    plain_lines = [
        f"Entry: `{entry_s}`",
        f"SL: `{sl_s}`",
        f"{tp_r_lbl}: `{tp_s}`",
    ]
    tg_lines = [
        f"<b>{esc(title)}</b>",
        f"Entry: <code>{esc(entry_s)}</code>",
        f"SL: <code>{esc(sl_s)}</code>",
        f"{esc(tp_r_lbl)}: <code>{esc(tp_s)}</code>",
    ]
    if lot_dc_line:
        plain_lines.append(lot_dc_line)
        tg_lines.append(lot_tg_line)
    if poi_dc_line:
        plain_lines.append(poi_dc_line)
        tg_lines.append(poi_tg_line)
    plain_lines.append("Price approaching zone")
    tg_lines.append("Price approaching zone")
    return title, plain_lines, "\n".join(tg_lines), color


def _compute_active_limits_with_meta(
    refresh: bool = False,
) -> tuple[list[dict], set[str], set[str], set[str], dict[str, dict]]:
    items_to_scan = list(WATCHLIST)
    expected_keys: set[str] = set()
    for item in items_to_scan:
        key = item["key"]
        mode = item["mode"]
        if mode == "fx_p4":
            expected_keys.add(f"{key}|1D")
            if key in FX_4H_FB_PAIRS:
                expected_keys.add(f"{key}|4H")
        elif mode in {"us100_vol_sd", "xau_donchian", "btc_squeeze"}:
            expected_keys.add(f"{key}|4H")

    def _load_pair(item: dict):
        sym = item["yf"]
        try:
            ohlc_d1 = fetch_ticker_history(sym, force_refresh=refresh, allow_yf_fallback=False)
        except Exception:
            ohlc_d1 = pd.DataFrame()
        try:
            ohlc_1h = fetch_ticker_1h(sym, force_refresh=False, allow_yf_fallback=False)
        except Exception:
            ohlc_1h = pd.DataFrame()
        ohlc_5m = fetch_ticker_5m_recent(sym)
        return item, ohlc_d1, ohlc_1h, ohlc_5m

    # Max 3 paralelní vlákna proti HTTP 429 na Dukascopy (1 společné 1H+5m stažení na trh slouží pro NY-Close 1D i 4H!)
    with ThreadPoolExecutor(max_workers=3) as ex:
        loaded = list(ex.map(_load_pair, items_to_scan))

    limits = []
    fetched_keys: set[str] = set()
    all_valid_ids: set[str] = set()
    market_context: dict[str, dict] = {}

    for item, ohlc_d1, ohlc_1h, ohlc_5m in loaded:
        mode = item["mode"]
        sym = item["yf"]
        key = item["key"]

        if len(ohlc_d1) < 25:
            continue

        is_ny_close = sym != "BTC-USD"
        ohlc_4h = resample_ohlcv_4h(ohlc_1h, ny_close=is_ny_close) if not ohlc_1h.empty else pd.DataFrame()
        price_d1 = float(ohlc_d1["Close"].iloc[-1])
        price = float(ohlc_1h["Close"].iloc[-1]) if not ohlc_1h.empty else price_d1
        decimals = get_decimals(sym, price)
        d1_bias = compute_d1_ema200_bias(ohlc_d1, ny_close=is_ny_close)
        d1_ema50_bias = compute_d1_ema50_bias(ohlc_d1, ny_close=is_ny_close)
        pip_mult, unit = get_pip_multiplier(sym)
        market_context[key] = {
            "df": ohlc_4h if not ohlc_4h.empty else ohlc_d1,
            "df_1h": ohlc_1h,
            "df_5m": ohlc_5m,
            "d1_bias": d1_bias,
            "price": price,
            "decimals": decimals,
        }

        # ------------------------------------------------------------------
        # A) 20 FX PÁRŮ: 1D DAILY S&D + 1D EMA200 (SL 0%, 2R, platnost 180 d.)
        # ------------------------------------------------------------------
        if mode == "fx_p4":
            fetched_keys.add(f"{key}|1D")
            market_context[f"{key}|1D"] = {
                "df": ohlc_d1,
                "df_1h": ohlc_1h,
                "df_5m": ohlc_5m,
                "d1_bias": d1_bias,
                "price": price,
                "decimals": decimals,
            }
            sd_1d = detect_fresh_sd_zones(
                ohlc_d1, symbol=sym, decimals=decimals, timeframe="1D",
                sl_buffer=0.0, min_vol_mult=0.0, d1_bias=d1_bias,
                max_age_days=MAX_ZONE_AGE_DAYS_1D,
            )
            for az in sd_1d.get("all_aligned_zones", []):
                all_valid_ids.add(f"{key}|1D|{az['type']}|{az['created_at']}|{float(az['proximal']):.{decimals}f}")

            z1d = sd_1d["demand"] if d1_bias == "LONG" else sd_1d["supply"]
            if z1d:
                entry_val = float(z1d["proximal"])
                zid = f"{key}|1D|{z1d['type']}|{z1d['created_at']}|{entry_val:.{decimals}f}"
                all_valid_ids.add(zid)
                limits.append({
                    "zone_id": zid,
                    "key": key,
                    "yf": sym,
                    "group": item["group"],
                    "mode": "fx_1d_sd",
                    "timeframe": "1D",
                    "strategy_label": "1D S&D",
                    "order_type": "BUY LIMIT" if z1d["type"] == "DEMAND" else "SELL LIMIT",
                    "direction": z1d["direction"],
                    "d1_bias": d1_bias,
                    "price": round(price, decimals),
                    "entry": round(entry_val, decimals),
                    "distal": z1d["distal"],
                    "sl": z1d["sl"],
                    "tp": z1d["tp_2r"],
                    "tp_poi": z1d.get("tp_poi"),
                    "rr_to_poi": z1d.get("rr_to_poi"),
                    "decimals": decimals,
                    "distance": z1d["distance"],
                    "distance_pct": z1d.get("distance_pct", 0.0),
                    "distance_atr": z1d["distance_atr"],
                    "risk_size": z1d["risk_size"],
                    "width": z1d["width"],
                    "unit": unit,
                    "sl_buffer_pct": 0,
                    "a_plus": _is_sd_a_plus(z1d, d1_ema50_bias),
                    "vol_confirmed": False,
                    "leg_vol_mult": z1d.get("leg_vol_mult"),
                    "corr_group": CORR_GROUPS.get(key),
                    "created_at": z1d["created_at"],
                    "bars_ago": z1d.get("bars_ago", 99),
                    "age_days": z1d.get("age_days", 0.0),
                    "days_left": z1d.get("days_left", float(MAX_ZONE_AGE_DAYS_1D)),
                    "expires_at": z1d.get("expires_at"),
                    "max_age_days": MAX_ZONE_AGE_DAYS_1D,
                    "is_fresh_24h": bool(z1d.get("bars_ago", 99) <= 2),
                    "near_zone": bool(z1d["distance_atr"] <= 1.0),
                })

            # --------------------------------------------------------------
            # B) 7 IS-VYBRANÝCH FX PÁRŮ NAVÍC: 4H FVG + BOS S&D (SL 0%, 50 d.)
            # --------------------------------------------------------------
            if key in FX_4H_FB_PAIRS and len(ohlc_4h) >= 35:
                fetched_keys.add(f"{key}|4H")
                market_context[f"{key}|4H"] = {
                    "df": ohlc_4h,
                    "df_1h": ohlc_1h,
                    "df_5m": ohlc_5m,
                    "d1_bias": d1_bias,
                    "price": price,
                    "decimals": decimals,
                }
                sd_4h = detect_fresh_sd_zones(
                    ohlc_4h, symbol=sym, decimals=decimals, timeframe="4H",
                    sl_buffer=0.0, min_vol_mult=0.0, d1_bias=d1_bias,
                    max_age_days=MAX_ZONE_AGE_DAYS_4H,
                    require_fvg=True, require_bos=True, bos_lookback=10,
                )
                for az in sd_4h.get("all_aligned_zones", []):
                    all_valid_ids.add(f"{key}|4H_FB|{az['type']}|{az['created_at']}|{float(az['proximal']):.{decimals}f}")

                z4h = sd_4h["demand"] if d1_bias == "LONG" else sd_4h["supply"]
                if z4h:
                    entry_val = float(z4h["proximal"])
                    zid = f"{key}|4H_FB|{z4h['type']}|{z4h['created_at']}|{entry_val:.{decimals}f}"
                    all_valid_ids.add(zid)
                    limits.append({
                        "zone_id": zid,
                        "key": key,
                        "yf": sym,
                        "group": item["group"],
                        "mode": "fx_4h_fb",
                        "timeframe": "4H",
                        "strategy_label": "4H FVG+BOS",
                        "order_type": "BUY LIMIT" if z4h["type"] == "DEMAND" else "SELL LIMIT",
                        "direction": z4h["direction"],
                        "d1_bias": d1_bias,
                        "price": round(price, decimals),
                        "entry": round(entry_val, decimals),
                        "distal": z4h["distal"],
                        "sl": z4h["sl"],
                        "tp": z4h["tp_2r"],
                        "tp_poi": z4h.get("tp_poi"),
                        "rr_to_poi": z4h.get("rr_to_poi"),
                        "decimals": decimals,
                        "distance": z4h["distance"],
                        "distance_pct": z4h.get("distance_pct", 0.0),
                        "distance_atr": z4h["distance_atr"],
                        "risk_size": z4h["risk_size"],
                        "width": z4h["width"],
                        "unit": unit,
                        "sl_buffer_pct": 0,
                        "a_plus": _is_sd_a_plus(z4h, d1_ema50_bias),
                        "vol_confirmed": False,
                        "leg_vol_mult": z4h.get("leg_vol_mult"),
                        "corr_group": CORR_GROUPS.get(key),
                        "created_at": z4h["created_at"],
                        "bars_ago": z4h.get("bars_ago", 99),
                        "age_days": z4h.get("age_days", 0.0),
                        "days_left": z4h.get("days_left", float(MAX_ZONE_AGE_DAYS_4H)),
                        "expires_at": z4h.get("expires_at"),
                        "max_age_days": MAX_ZONE_AGE_DAYS_4H,
                        "is_fresh_24h": bool(z4h.get("bars_ago", 99) <= 6),
                        "near_zone": bool(z4h["distance_atr"] <= 1.2),
                    })

        # ------------------------------------------------------------------
        # C) US100.CASH SPOT: 4H Vol >= 1.2× + S&D + 1D EMA200 (SL +20%, 3R)
        # ------------------------------------------------------------------
        elif mode == "us100_vol_sd" and len(ohlc_4h) >= 35:
            fetched_keys.add(f"{key}|4H")
            market_context[f"{key}|4H"] = {
                "df": ohlc_4h,
                "df_1h": ohlc_1h,
                "df_5m": ohlc_5m,
                "d1_bias": d1_bias,
                "price": price,
                "decimals": decimals,
            }
            sd_4h = detect_fresh_sd_zones(
                ohlc_4h, symbol=sym, decimals=decimals, timeframe="4H",
                sl_buffer=0.20, min_vol_mult=1.2, d1_bias=d1_bias,
                max_age_days=MAX_ZONE_AGE_DAYS_4H,
                tp_r=US100_TP_R,
            )
            for az in sd_4h.get("all_aligned_zones", []):
                all_valid_ids.add(f"{key}|4H_VOL|{az['type']}|{az['created_at']}|{float(az['proximal']):.{decimals}f}")

            z = sd_4h["demand"] if d1_bias == "LONG" else sd_4h["supply"]
            if z:
                entry_val = float(z["proximal"])
                zid = f"{key}|4H_VOL|{z['type']}|{z['created_at']}|{entry_val:.{decimals}f}"
                all_valid_ids.add(zid)
                limits.append({
                    "zone_id": zid,
                    "key": key,
                    "yf": sym,
                    "group": item["group"],
                    "mode": "us100_vol_sd",
                    "timeframe": "4H",
                    "strategy_label": "4H Vol 1.2× S&D 3R",
                    "order_type": "BUY LIMIT" if z["type"] == "DEMAND" else "SELL LIMIT",
                    "direction": z["direction"],
                    "d1_bias": d1_bias,
                    "price": round(price, decimals),
                    "entry": round(entry_val, decimals),
                    "distal": z["distal"],
                    "sl": z["sl"],
                    "tp": z["tp_2r"],
                    "tp_r": float(US100_TP_R),
                    "tp_poi": z.get("tp_poi"),
                    "rr_to_poi": z.get("rr_to_poi"),
                    "decimals": decimals,
                    "distance": z["distance"],
                    "distance_pct": z.get("distance_pct", 0.0),
                    "distance_atr": z["distance_atr"],
                    "risk_size": z["risk_size"],
                    "width": z["width"],
                    "unit": unit,
                    "sl_buffer_pct": 20,
                    "a_plus": _is_sd_a_plus(z, d1_ema50_bias),
                    "vol_confirmed": True,
                    "leg_vol_mult": z.get("leg_vol_mult"),
                    "corr_group": None,
                    "created_at": z["created_at"],
                    "bars_ago": z.get("bars_ago", 99),
                    "age_days": z.get("age_days", 0.0),
                    "days_left": z.get("days_left", float(MAX_ZONE_AGE_DAYS_4H)),
                    "expires_at": z.get("expires_at"),
                    "max_age_days": MAX_ZONE_AGE_DAYS_4H,
                    "is_fresh_24h": bool(z.get("bars_ago", 99) <= 6),
                    "near_zone": bool(z["distance_atr"] <= 1.2),
                })

        # ------------------------------------------------------------------
        # D) XAUUSD SPOT: 4H DONCHIAN 30/15 TRAILING + 1D EMA200 (SL 2×ATR)
        # ------------------------------------------------------------------
        elif mode == "xau_donchian" and len(ohlc_4h) >= 50:
            fetched_keys.add(f"{key}|4H")
            market_context[f"{key}|4H"] = {
                "df": ohlc_4h,
                "df_1h": ohlc_1h,
                "df_5m": ohlc_5m,
                "d1_bias": d1_bias,
                "price": price,
                "decimals": decimals,
            }
            dc = detect_donchian_setup(ohlc_4h, ohlc_d1, d1_bias=d1_bias, decimals=decimals, entry_lb=30, exit_lb=15, atr_sl_mult=2.0)
            if dc:
                is_active = dc["state"] == "active_trend"
                # ID pro active_trend je vázané na přesný čas průrazové svíčky (stabilní hned po close i po otevření další svíčky)
                if is_active:
                    bo_ts = dc.get("breakout_at") or dc["created_at"]
                    zid = f"{key}|4H|DONCHIAN_ACTIVE|{dc['direction']}|{bo_ts}"
                    dist_raw = abs(price - dc["trailing_sl"])
                    dist_atr = round(dist_raw / dc["atr_4h"], 2) if dc["atr_4h"] > 0 else 0.0
                    order_type = f"AKTIVNÍ {dc['direction']} ({dc['open_r']:+.1f}R)"
                else:
                    # Čekající breakout úroveň zobrazíme v tabulce, ale nespamujeme při každé 4H změně high/low
                    zid = f"{key}|4H|DONCHIAN_WAIT|{dc['direction']}"
                    dist_raw = dc["dist_to_breakout"]
                    dist_atr = dc["dist_atr"]
                    order_type = "ČEKÁ LONG (30b Close)" if dc["direction"] == "LONG" else "ČEKÁ SHORT (30b Close)"

                all_valid_ids.add(zid)
                limits.append({
                    "zone_id": zid,
                    "key": key,
                    "yf": sym,
                    "group": item["group"],
                    "mode": "xau_donchian",
                    "donchian_state": dc["state"],
                    "timeframe": "4H",
                    "strategy_label": "4H Donchian 30/15",
                    "order_type": order_type,
                    "direction": dc["direction"],
                    "d1_bias": d1_bias,
                    "price": round(price, decimals),
                    "entry": dc["entry"],
                    "distal": dc["init_sl"],
                    "sl": dc["trailing_sl"] if is_active else dc["init_sl"],
                    "trailing_sl": dc["trailing_sl"],
                    "tp": None,
                    "tp_poi": None,
                    "rr_to_poi": None,
                    "open_r": dc.get("open_r", 0.0),
                    "decimals": decimals,
                    "distance": round(dist_raw * pip_mult, 1),
                    "distance_pct": round((dist_raw / price) * 100.0, 2) if price > 0 else 0.0,
                    "distance_atr": dist_atr,
                    "risk_size": dc["risk_size"],
                    "width": dc["risk_size"],
                    "unit": unit,
                    "sl_buffer_pct": 0,
                    "a_plus": False,
                    "vol_confirmed": False,
                    "leg_vol_mult": None,
                    "corr_group": None,
                    "created_at": dc["created_at"],
                    "bars_ago": dc.get("bars_in_trade", 0),
                    "age_days": None,
                    "days_left": None,
                    "expires_at": None,
                    "max_age_days": None,
                    "is_fresh_24h": bool(is_active and dc.get("bars_in_trade", 99) <= 6),
                    "near_zone": bool((not is_active) and dist_atr <= 0.8),
                    "suppress_new_alert": not is_active,
                })

        # ------------------------------------------------------------------
        # E) BTCUSD SPOT: 4H BB/KC SQUEEZE + 3×ATR CHANDELIER TRAILING + 1D EMA200
        # ------------------------------------------------------------------
        elif mode == "btc_squeeze" and len(ohlc_4h) >= 55:
            fetched_keys.add(f"{key}|4H")
            market_context[f"{key}|4H"] = {
                "df": ohlc_4h,
                "df_1h": ohlc_1h,
                "df_5m": ohlc_5m,
                "d1_bias": d1_bias,
                "price": price,
                "decimals": decimals,
            }
            sq = detect_btc_squeeze_setup(ohlc_4h, ohlc_d1, d1_bias=d1_bias, decimals=decimals, sl_atr_mult=2.0, trail_atr_mult=3.0)
            if sq:
                is_active = sq["state"] == "active_trend"
                if is_active:
                    bo_ts = sq.get("breakout_at") or sq["created_at"]
                    zid = f"{key}|4H|SQUEEZE_ACTIVE|{sq['direction']}|{bo_ts}"
                    dist_raw = abs(price - sq["trailing_sl"])
                    dist_atr = round(dist_raw / sq["atr_4h"], 2) if sq["atr_4h"] > 0 else 0.0
                    order_type = f"AKTIVNÍ {sq['direction']} ({sq['open_r']:+.1f}R)"
                else:
                    zid = f"{key}|4H|SQUEEZE_WAIT|{sq['direction']}"
                    dist_raw = sq["dist_to_breakout"]
                    dist_atr = sq["dist_atr"]
                    sq_pfx = "SQUEEZE ON" if sq.get("squeeze_active") else "ČEKÁ SQUEEZE"
                    order_type = f"{sq_pfx} ({sq['direction']})"

                all_valid_ids.add(zid)
                limits.append({
                    "zone_id": zid,
                    "key": key,
                    "yf": sym,
                    "group": item["group"],
                    "mode": "btc_squeeze",
                    "donchian_state": sq["state"],
                    "squeeze_active": bool(sq.get("squeeze_active", False)),
                    "timeframe": "4H",
                    "strategy_label": "4H BB/KC Squeeze",
                    "order_type": order_type,
                    "direction": sq["direction"],
                    "d1_bias": d1_bias,
                    "price": round(price, decimals),
                    "entry": sq["entry"],
                    "distal": sq["init_sl"],
                    "sl": sq["trailing_sl"] if is_active else sq["init_sl"],
                    "trailing_sl": sq["trailing_sl"],
                    "tp": None,
                    "tp_poi": None,
                    "rr_to_poi": None,
                    "open_r": sq.get("open_r", 0.0),
                    "decimals": decimals,
                    "distance": round(dist_raw * pip_mult, 1),
                    "distance_pct": round((dist_raw / price) * 100.0, 2) if price > 0 else 0.0,
                    "distance_atr": dist_atr,
                    "risk_size": sq["risk_size"],
                    "width": sq["risk_size"],
                    "unit": unit,
                    "sl_buffer_pct": 0,
                    "a_plus": False,
                    "vol_confirmed": False,
                    "leg_vol_mult": None,
                    "corr_group": None,
                    "created_at": sq["created_at"],
                    "bars_ago": sq.get("bars_in_trade", 0),
                    "age_days": None,
                    "days_left": None,
                    "expires_at": None,
                    "max_age_days": None,
                    "is_fresh_24h": bool(is_active and sq.get("bars_in_trade", 99) <= 6),
                    "near_zone": bool((not is_active) and sq.get("squeeze_active") and dist_atr <= 0.8),
                    "suppress_new_alert": not is_active,
                })

    price_map = {
        k: float(v["price"])
        for k, v in market_context.items()
        if "|" not in k and isinstance(v, dict) and v.get("price") is not None
    }
    for lim in limits:
        sl_for_lot = lim.get("distal") if (_is_trailing_mode(lim.get("mode")) and lim.get("distal") is not None) else lim.get("sl")
        est_l, est_r = _estimate_ftmo_lot(lim.get("key", ""), lim.get("entry"), sl_for_lot, price_map=price_map)
        lim["est_lots"] = est_l
        lim["est_lot_risk_usd"] = est_r

    limits.sort(key=lambda x: (0 if x.get("donchian_state") == "active_trend" else 1, x["distance_atr"], x["distance_pct"]))
    return limits, fetched_keys, all_valid_ids, expected_keys, market_context


def compute_active_limits(refresh: bool = False) -> list[dict]:
    limits, _, _, _, _ = _compute_active_limits_with_meta(refresh=refresh)
    return limits


def _infer_zone_direction(zid: str, info: dict) -> str | None:
    d = str(info.get("direction") or "").upper()
    if d in {"LONG", "SHORT"}:
        return d
    ot = str(info.get("order_type") or "").upper()
    if "BUY" in ot or "LONG" in ot:
        return "LONG"
    if "SELL" in ot or "SHORT" in ot:
        return "SHORT"
    zid_u = str(zid or "").upper()
    if "|DEMAND|" in zid_u:
        return "LONG"
    if "|SUPPLY|" in zid_u:
        return "SHORT"
    return None


def _is_zone_expired(info: dict, now_utc: datetime, df: pd.DataFrame | None = None) -> bool:
    if info.get("mode") == "xau_donchian":
        return False
    max_days = info.get("max_age_days")
    if max_days is None:
        tf = info.get("timeframe", "4H")
        max_days = MAX_ZONE_AGE_DAYS_1D if tf == "1D" else MAX_ZONE_AGE_DAYS_4H
    created_s = info.get("created_at")
    if created_s:
        try:
            fmt = "%Y-%m-%d %H:%M" if len(str(created_s)) > 10 else "%Y-%m-%d"
            cdt = datetime.strptime(str(created_s), fmt)
            if (now_utc - cdt).total_seconds() >= float(max_days) * 86400.0:
                return True
            if df is not None and not df.empty:
                last_ts = pd.Timestamp(df.index[-1])
                if last_ts.tz is not None:
                    last_ts = last_ts.tz_convert("UTC").tz_localize(None)
                bar_age_days = round(max(0.0, float((last_ts - pd.Timestamp(cdt)).total_seconds() / 86400.0)), 1)
                if bar_age_days > float(max_days):
                    return True
            return False
        except Exception:
            pass
    exp_s = info.get("expires_at")
    if exp_s:
        try:
            edt = datetime.strptime(str(exp_s)[:10], "%Y-%m-%d")
            return now_utc >= edt
        except Exception:
            pass
    return False


def _zone_legout_close_utc(zid: str, info: dict) -> pd.Timestamp | None:
    created_s = str(info.get("created_at") or "").strip()
    if not created_s:
        return None
    tf = str(info.get("timeframe") or ("1D" if "|1D|" in str(zid) else "4H")).upper()
    try:
        if tf == "1D" and len(created_s) <= 10:
            ny_close_ts = pd.Timestamp(f"{created_s[:10]} 17:00", tz="America/New_York")
            return ny_close_ts.tz_convert("UTC").tz_localize(None)
        c_ts = pd.Timestamp(created_s)
        if c_ts.tz is not None:
            c_ts = c_ts.tz_convert("UTC").tz_localize(None)
        return c_ts + pd.Timedelta(hours=4)
    except Exception:
        return None


def _scan_post_entry_sl_tp(
    direction: str,
    sl: float | None,
    tp: float | None,
    eps: float,
    entry_hit_ts: pd.Timestamp,
    df_1h: pd.DataFrame | None,
    df_5m: pd.DataFrame | None,
    df_tf: pd.DataFrame | None,
    curr_price: float | None,
) -> tuple[str | None, pd.Timestamp | None]:
    """
    Zkontroluje v chronologickém pořadí po vstupu do obchodu, zda cena zasáhla SL (-1R) nebo TP (+2R).
    Na samotné vstupní svíčce kontroluje pouze SL (ochrana před High/Low vzniklým před dotykem Entry),
    na všech následujících svíčkách i na finální ceně Close kontroluje SL (prioritně) a poté TP.
    """
    if entry_hit_ts.tz is not None:
        entry_hit_ts = entry_hit_ts.tz_convert("UTC").tz_localize(None)

    bars_to_check: list[tuple[pd.Timestamp, float, float, bool]] = []
    has_5m = df_5m is not None and not df_5m.empty
    has_1h = df_1h is not None and not df_1h.empty

    if has_5m and has_1h:
        first_5m_hour = pd.Timestamp(df_5m.index[0]).floor("1h")
        entry_hour = entry_hit_ts.floor("1h")
        if entry_hour < first_5m_hour:
            sub_1h = df_1h[(df_1h.index >= entry_hour) & (df_1h.index < first_5m_hour)]
            for ts, row in sub_1h.iterrows():
                ts_p = pd.Timestamp(ts)
                bars_to_check.append((ts_p, float(row["High"]), float(row["Low"]), ts_p > entry_hour))
            for ts, row in df_5m[df_5m.index >= first_5m_hour].iterrows():
                bars_to_check.append((pd.Timestamp(ts), float(row["High"]), float(row["Low"]), True))
        else:
            entry_5m = entry_hit_ts.floor("5min")
            for ts, row in df_5m[df_5m.index >= entry_5m].iterrows():
                ts_p = pd.Timestamp(ts)
                bars_to_check.append((ts_p, float(row["High"]), float(row["Low"]), ts_p > entry_5m))
            last_5m_hour = pd.Timestamp(df_5m.index[-1]).floor("1h")
            for ts, row in df_1h[df_1h.index > last_5m_hour].iterrows():
                bars_to_check.append((pd.Timestamp(ts), float(row["High"]), float(row["Low"]), True))
    elif has_1h:
        entry_hour = entry_hit_ts.floor("1h")
        for ts, row in df_1h[df_1h.index >= entry_hour].iterrows():
            ts_p = pd.Timestamp(ts)
            bars_to_check.append((ts_p, float(row["High"]), float(row["Low"]), ts_p > entry_hour))
    elif df_tf is not None and not df_tf.empty:
        for ts, row in df_tf[df_tf.index >= entry_hit_ts].iterrows():
            ts_p = pd.Timestamp(ts)
            bars_to_check.append((ts_p, float(row["High"]), float(row["Low"]), ts_p > entry_hit_ts))

    for bar_ts, hi, lo, allow_tp in bars_to_check:
        if direction == "LONG":
            if sl is not None and lo <= sl + eps:
                return "sl_hit", bar_ts
            if allow_tp and tp is not None and hi >= tp - eps:
                return "tp_hit", bar_ts
        else:
            if sl is not None and hi >= sl - eps:
                return "sl_hit", bar_ts
            if allow_tp and tp is not None and lo <= tp + eps:
                return "tp_hit", bar_ts

    if curr_price is not None:
        last_ts = bars_to_check[-1][0] if bars_to_check else entry_hit_ts
        if direction == "LONG":
            if sl is not None and curr_price <= sl + eps:
                return "sl_hit", last_ts
            if tp is not None and curr_price >= tp - eps:
                return "tp_hit", last_ts
        else:
            if sl is not None and curr_price >= sl - eps:
                return "sl_hit", last_ts
            if tp is not None and curr_price <= tp + eps:
                return "tp_hit", last_ts

    return None, None


def _evaluate_sd_trade_status(trade: dict, market_ctx: dict | None) -> dict:
    direction = _infer_zone_direction(str(trade.get("zone_id") or ""), trade) or "LONG"
    entry = float(trade["entry"])
    sl = float(trade["sl"]) if trade.get("sl") is not None else None
    tp = float(trade["tp"]) if trade.get("tp") is not None else None
    dec = int(trade.get("decimals") or (market_ctx.get("decimals") if market_ctx else 5) or 5)
    eps = 0.5 * (10.0 ** (-dec))

    df_tf = market_ctx.get("df") if market_ctx else None
    df_1h = market_ctx.get("df_1h") if market_ctx else None
    df_5m = market_ctx.get("df_5m") if market_ctx else None
    curr_price = (
        float(market_ctx["price"])
        if (market_ctx and market_ctx.get("price") is not None)
        else (float(df_tf["Close"].iloc[-1]) if (df_tf is not None and not df_tf.empty) else entry)
    )

    risk = abs(entry - sl) if sl is not None else 0.0
    if risk > 0:
        open_r = ((curr_price - entry) / risk) if direction == "LONG" else ((entry - curr_price) / risk)
    else:
        open_r = 0.0

    hit_s = str(trade.get("entry_hit_utc") or trade.get("opened_at_utc") or trade.get("opened_at") or "").strip()
    try:
        entry_hit_ts = pd.Timestamp(hit_s) if hit_s else pd.Timestamp(datetime.now(timezone.utc).replace(tzinfo=None))
    except Exception:
        entry_hit_ts = pd.Timestamp(datetime.now(timezone.utc).replace(tzinfo=None))

    outcome, exit_ts = _scan_post_entry_sl_tp(
        direction=direction,
        sl=sl,
        tp=tp,
        eps=eps,
        entry_hit_ts=entry_hit_ts,
        df_1h=df_1h,
        df_5m=df_5m,
        df_tf=df_tf,
        curr_price=curr_price,
    )
    if outcome == "sl_hit":
        return {
            "closed": True,
            "outcome": "sl_hit",
            "closed_r": -1.0,
            "open_r": -1.0,
            "price": curr_price,
            "exit_utc": exit_ts.strftime("%Y-%m-%d %H:%M:%S") if exit_ts is not None else None,
        }
    if outcome == "tp_hit":
        tp_r_val = _trade_tp_r(trade)
        return {
            "closed": True,
            "outcome": "tp_hit",
            "closed_r": tp_r_val,
            "open_r": tp_r_val,
            "price": curr_price,
            "exit_utc": exit_ts.strftime("%Y-%m-%d %H:%M:%S") if exit_ts is not None else None,
        }
    return {
        "closed": False,
        "outcome": None,
        "closed_r": None,
        "open_r": round(open_r, 2),
        "price": curr_price,
        "exit_utc": None,
    }


def _classify_disappeared_zone(
    zid: str,
    info: dict,
    market_ctx: dict | None,
    now_utc: datetime,
) -> dict:
    """
    Rozliší, proč sledovaná zóna zmizela z čekajících limitů:
      - 'activated': cena dosáhla Entry (proximal) -> limit se aktivoval / vyplnil
      - 'expired': zóna vypršela (50 d. pro 4H / 180 d. pro 1D) bez aktivace -> zrušit limit
      - 'invalidated': zóna přestala platit bez aktivace (např. změna 1D EMA200 trendu) -> zrušit limit
    """
    if _is_trailing_mode(info.get("mode")):
        return {"reason": "invalidated", "detail": "stop_hit", "sl_touched": True, "tp_touched": False, "first_hit_utc": None}

    df = market_ctx.get("df") if market_ctx else None
    df_1h = market_ctx.get("df_1h") if market_ctx else None
    df_5m = market_ctx.get("df_5m") if market_ctx else None
    expired = _is_zone_expired(info, now_utc, df=df)
    direction = _infer_zone_direction(zid, info)
    entry_raw = info.get("entry")
    sl_raw = info.get("sl")
    tp_raw = info.get("tp")

    touched_entry = False
    sl_touched = False
    tp_touched = False
    first_hit_ts = None
    precise_hit_utc = None

    if df is not None and (not df.empty) and entry_raw is not None and direction in {"LONG", "SHORT"}:
        entry = float(entry_raw)
        sl = float(sl_raw) if sl_raw is not None else None
        tp = float(tp_raw) if tp_raw is not None else None
        dec = int(info.get("decimals") or (market_ctx.get("decimals") if market_ctx else 5) or 5)
        eps = 0.5 * (10.0 ** (-dec))
        curr_price = (
            float(market_ctx["price"])
            if (market_ctx and market_ctx.get("price") is not None)
            else float(df["Close"].iloc[-1])
        )

        post = None
        created_s = info.get("created_at")
        if created_s:
            try:
                created_ts = pd.Timestamp(str(created_s))
                if created_ts.tz is not None:
                    created_ts = created_ts.tz_convert("UTC").tz_localize(None)
                post = df[df.index > created_ts]
            except Exception:
                post = None
        if post is None:
            post = df.tail(2)

        if direction == "LONG":
            hit_bars = post[post["Low"] <= entry + eps] if not post.empty else post
            if not hit_bars.empty:
                touched_entry = True
                first_hit_ts = pd.Timestamp(hit_bars.index[0])
            elif curr_price <= entry + eps:
                touched_entry = True
                first_hit_ts = pd.Timestamp(df.index[-1])
        else:
            hit_bars = post[post["High"] >= entry - eps] if not post.empty else post
            if not hit_bars.empty:
                touched_entry = True
                first_hit_ts = pd.Timestamp(hit_bars.index[0])
            elif curr_price >= entry - eps:
                touched_entry = True
                first_hit_ts = pd.Timestamp(df.index[-1])

        if first_hit_ts is not None and first_hit_ts.tz is not None:
            first_hit_ts = first_hit_ts.tz_convert("UTC").tz_localize(None)

        leg_close_utc = _zone_legout_close_utc(zid, info)
        if leg_close_utc is not None:
            if df_1h is not None and not df_1h.empty:
                p1h = df_1h[df_1h.index >= leg_close_utc]
                h1_hits = p1h[p1h["Low"] <= entry + eps] if direction == "LONG" else p1h[p1h["High"] >= entry - eps]
                if not h1_hits.empty:
                    touched_entry = True
                    precise_hit_utc = pd.Timestamp(h1_hits.index[0])
                    if first_hit_ts is None:
                        first_hit_ts = precise_hit_utc
            if df_5m is not None and not df_5m.empty:
                min_5m_start = max(leg_close_utc, precise_hit_utc.floor("1h")) if precise_hit_utc is not None else leg_close_utc
                p5m = df_5m[df_5m.index >= min_5m_start]
                m5_hits = p5m[p5m["Low"] <= entry + eps] if direction == "LONG" else p5m[p5m["High"] >= entry - eps]
                if not m5_hits.empty:
                    touched_entry = True
                    precise_hit_utc = pd.Timestamp(m5_hits.index[0])
                    if first_hit_ts is None:
                        first_hit_ts = precise_hit_utc

        if touched_entry:
            eff_hit_utc = precise_hit_utc if precise_hit_utc is not None else (first_hit_ts or pd.Timestamp(now_utc))
            outcome, _ = _scan_post_entry_sl_tp(
                direction=direction,
                sl=sl,
                tp=tp,
                eps=eps,
                entry_hit_ts=eff_hit_utc,
                df_1h=df_1h if precise_hit_utc is not None else None,
                df_5m=df_5m if precise_hit_utc is not None else None,
                df_tf=post if (precise_hit_utc is None and post is not None) else df,
                curr_price=curr_price,
            )
            sl_touched = outcome == "sl_hit"
            tp_touched = outcome == "tp_hit"
            precise_hit_utc = eff_hit_utc

    hit_iso = precise_hit_utc.strftime("%Y-%m-%d %H:%M:%S") if precise_hit_utc is not None else None

    if expired:
        expires_ts = None
        max_days = info.get("max_age_days")
        if max_days is None:
            tf = info.get("timeframe", "4H")
            max_days = MAX_ZONE_AGE_DAYS_1D if tf == "1D" else MAX_ZONE_AGE_DAYS_4H
        created_s = info.get("created_at")
        if created_s:
            try:
                c_ts = pd.Timestamp(str(created_s))
                if c_ts.tz is not None:
                    c_ts = c_ts.tz_convert("UTC").tz_localize(None)
                expires_ts = c_ts + pd.Timedelta(days=int(max_days))
            except Exception:
                expires_ts = None
        if touched_entry and first_hit_ts is not None and expires_ts is not None and first_hit_ts < expires_ts:
            detail = "sl_touched" if sl_touched else ("tp_touched" if tp_touched else "entry_hit")
            return {
                "reason": "activated",
                "detail": detail,
                "sl_touched": sl_touched,
                "tp_touched": tp_touched,
                "first_hit_utc": hit_iso,
            }
        return {"reason": "expired", "detail": "expired", "sl_touched": False, "tp_touched": False, "first_hit_utc": None}

    if touched_entry:
        detail = "sl_touched" if sl_touched else ("tp_touched" if tp_touched else "entry_hit")
        return {
            "reason": "activated",
            "detail": detail,
            "sl_touched": sl_touched,
            "tp_touched": tp_touched,
            "first_hit_utc": hit_iso,
        }

    curr_d1_bias = market_ctx.get("d1_bias") if market_ctx else None
    if curr_d1_bias and direction and curr_d1_bias != direction:
        return {"reason": "invalidated", "detail": "trend_flip", "sl_touched": False, "tp_touched": False, "first_hit_utc": None}

    return {"reason": "invalidated", "detail": "no_longer_valid", "sl_touched": False, "tp_touched": False, "first_hit_utc": None}


def _format_digest_event_block(kind: str, item: dict) -> tuple[str, list[str], str, int]:
    esc = html.escape
    dec = int(item.get("decimals", 5) or 5)
    key = str(item.get("key") or "").strip()
    direction = _infer_zone_direction(str(item.get("zone_id") or ""), item) or "LONG"
    side = "BUY" if direction == "LONG" else "SELL"
    dot = _dir_dot(direction)

    if kind in {"new", "near"}:
        lim_payload = {
            **item,
            "decimals": dec,
            "direction": direction,
            "entry": float(item["entry"]) if item.get("entry") is not None else 0.0,
            "sl": float(item["sl"]) if item.get("sl") is not None else 0.0,
        }
        return _format_limit_alert_payload(lim_payload, kind)

    if kind == "tp_hit":
        r_hit = float(item.get("closed_r") if item.get("closed_r") is not None else _trade_tp_r(item))
        r_str = _fmt_r_int_or_dec(r_hit)
        title = f"✅ TP HIT (+{r_str}R): {dot} {key} {side}".strip()
        return title, [], f"<b>{esc(title)}</b>", 0x10B981

    if kind == "sl_hit":
        title = f"❌ SL HIT (-1R): {dot} {key} {side}".strip()
        return title, [], f"<b>{esc(title)}</b>", 0xEF4444

    if kind == "stop_hit":
        r_val = float(item.get("closed_r", 0.0) or 0.0)
        dir_lbl = str(item.get("direction") or direction).upper()
        x_dot = _dir_dot(dir_lbl)
        t_badge = "🟠" if (item.get("mode") == "btc_squeeze" or key == "BTCUSD") else "🟡"
        s_ico = "✅" if r_val >= 0 else "⚠️"
        title = f"{t_badge} {x_dot} {key or 'XAUUSD'} {dir_lbl}".strip()
        plain = [f"{s_ico} STOP HIT (*{r_val:+.1f}R*)"]
        tg_html = f"<b>{esc(title)}</b>\n{s_ico} STOP HIT (<i>{r_val:+.1f}R</i>)"
        return title, plain, tg_html, (0x10B981 if r_val >= 0 else 0xF59E0B)

    if kind == "trailing_update":
        prev_s = f"{float(item['prev_trailing_sl']):.{dec}f}"
        new_s = f"{float(item['trailing_sl']):.{dec}f}"
        open_r = float(item.get("open_r", 0.0) or 0.0)
        dir_lbl = str(item.get("direction") or direction).upper()
        x_dot = _dir_dot(dir_lbl)
        t_badge = "🟠" if (item.get("mode") == "btc_squeeze" or key == "BTCUSD") else "🟡"
        title = f"{t_badge} {x_dot} {key or 'XAUUSD'} {dir_lbl}:"
        plain = ["Move SL", f"`{prev_s}` → `{new_s}`", f"*{open_r:+.1f}R*"]
        tg_html = (
            f"<b>{esc(title)}</b>\n"
            f"Move SL\n"
            f"<code>{esc(prev_s)}</code> → <code>{esc(new_s)}</code>\n"
            f"<i>{open_r:+.1f}R</i>"
        )
        return title, plain, tg_html, 0x10B981

    e_txt = f"{float(item['entry']):.{dec}f}" if item.get("entry") is not None else "—"
    sl_txt = f"{float(item['sl']):.{dec}f}" if item.get("sl") is not None else "—"
    tp_val = item.get("tp")
    tp_txt = f"{float(tp_val):.{dec}f}" if tp_val is not None else None
    tp_r_lbl = f"TP (1:{_fmt_r_int_or_dec(_trade_tp_r(item))}R)"
    lot_dc_line, lot_tg_line = _format_lot_lines(item)

    if kind == "activated":
        title = f"🎯 ACTIVATED: {dot} {key} {side}".strip()
        plain = [f"Entry: `{e_txt}`", f"SL: `{sl_txt}`"]
        tg_lines = [
            f"<b>{esc(title)}</b>",
            f"Entry: <code>{esc(e_txt)}</code>",
            f"SL: <code>{esc(sl_txt)}</code>",
        ]
        if tp_txt is not None:
            plain.append(f"{tp_r_lbl}: `{tp_txt}`")
            tg_lines.append(f"{esc(tp_r_lbl)}: <code>{esc(tp_txt)}</code>")
        if lot_dc_line:
            plain.append(lot_dc_line)
            tg_lines.append(lot_tg_line)
        return title, plain, "\n".join(tg_lines), 0x0EA5E9

    if kind == "locked":
        title = f"🔒 LOCKED: {dot} {key} {side}".strip()
        plain = [f"Entry: `{e_txt}`", "Delete Limit"]
        tg_html = f"<b>{esc(title)}</b>\nEntry: <code>{esc(e_txt)}</code>\nDelete Limit"
        return title, plain, tg_html, 0xF59E0B

    if kind == "expired":
        title = f"⏳ EXPIRED: {dot} {key} {side}".strip()
        plain = [f"Entry: `{e_txt}`", "Delete Limit"]
        tg_html = f"<b>{esc(title)}</b>\nEntry: <code>{esc(e_txt)}</code>\nDelete Limit"
        return title, plain, tg_html, 0xEF4444

    # kind == "invalidated"
    title = f"⚠️ INVALIDATED: {dot} {key} {side}".strip()
    plain = [f"Entry: `{e_txt}`", "Delete Limit"]
    tg_html = f"<b>{esc(title)}</b>\nEntry: <code>{esc(e_txt)}</code>\nDelete Limit"
    return title, plain, tg_html, 0xF59E0B


def _build_digest_batches(
    events: list[tuple[str, dict]],
    active_count: int,
    max_pos: int,
    hit_max_now: bool,
    xau_active: bool = False,
) -> list[dict]:
    """Seskupí více událostí z jedné kontroly do 1 stručné zprávy (rozdělí jen při překročení 3800 znaků)."""
    if not events:
        return []

    rendered_blocks = []
    for kind, item in events:
        b_title, b_plain, b_tg, b_col = _format_digest_event_block(kind, item)
        rendered_blocks.append({
            "kind": kind,
            "title": b_title,
            "plain": b_plain,
            "tg": b_tg,
            "color": b_col,
        })

    show_active_footer = bool(
        hit_max_now
        or any(k in {"activated", "sl_hit", "tp_hit"} for k, _ in events)
    )
    if show_active_footer:
        if hit_max_now and active_count >= max_pos:
            footer_tg = f"<b>Active: {active_count}/{max_pos} (MAX)</b>\nDelete Pending Limits"
            footer_dc = [f"**Active: {active_count}/{max_pos} (MAX)**", "Delete Pending Limits"]
        elif active_count >= max_pos:
            footer_tg = f"<i>Active: {active_count}/{max_pos} (MAX)</i>"
            footer_dc = [f"*Active: {active_count}/{max_pos} (MAX)*"]
        else:
            footer_tg = f"<i>Active: {active_count}/{max_pos}</i>"
            footer_dc = [f"*Active: {active_count}/{max_pos}*"]
    else:
        footer_tg = ""
        footer_dc = []

    chunks: list[list[dict]] = []
    cur: list[dict] = []
    cur_len = 0
    for blk in rendered_blocks:
        add_len = len(blk["tg"]) + 4
        if cur and (cur_len + add_len + len(footer_tg) + 10 > 3800):
            chunks.append(cur)
            cur = [blk]
            cur_len = len(blk["tg"])
        else:
            cur.append(blk)
            cur_len += add_len
    if cur:
        chunks.append(cur)

    batches: list[dict] = []
    for idx, chunk in enumerate(chunks):
        is_last = idx == len(chunks) - 1
        if len(chunk) == 1:
            blk = chunk[0]
            dc_title = blk["title"]
            dc_lines = list(blk["plain"])
            if is_last and footer_dc:
                if hit_max_now and active_count >= max_pos and dc_lines:
                    dc_lines.append("")
                dc_lines.extend(footer_dc)
            sep_tg = "\n\n" if (hit_max_now and active_count >= max_pos) else "\n"
            tg_text = f"{blk['tg']}{sep_tg}{footer_tg}" if (is_last and footer_tg) else blk["tg"]
            color = blk["color"]
            kind_out = blk["kind"]
        else:
            dc_title = f"UPDATE ({len(chunk)})"
            dc_lines = []
            for b_i, blk in enumerate(chunk):
                if b_i > 0:
                    dc_lines.append("")
                dc_lines.append(f"**{blk['title']}**")
                dc_lines.extend(blk["plain"])
            if is_last and footer_dc:
                dc_lines.append("")
                dc_lines.extend(footer_dc)
            tg_text = "\n\n".join(b["tg"] for b in chunk)
            if is_last and footer_tg:
                tg_text = f"{tg_text}\n\n{footer_tg}"
            color = chunk[0]["color"]
            kind_out = "digest"

        batches.append({
            "kind": kind_out,
            "title": dc_title,
            "plain": dc_lines,
            "tg_html": tg_text,
            "color": color,
            "titles_summary": " · ".join(b["title"] for b in chunk)[:180],
        })
    return batches


def sync_limits_and_alerts(
    refresh: bool = False,
    send_notifications: bool = False,
    ignore_enabled_flag: bool = False,
) -> dict:
    if send_notifications:
        with _DISPATCH_LOCK:
            return _sync_limits_and_alerts_impl(
                refresh=refresh,
                send_notifications=True,
                ignore_enabled_flag=ignore_enabled_flag,
            )
    return _sync_limits_and_alerts_impl(refresh=refresh, send_notifications=False, ignore_enabled_flag=False)


def _sync_limits_and_alerts_impl(
    refresh: bool = False,
    send_notifications: bool = False,
    ignore_enabled_flag: bool = False,
) -> dict:
    cfg = load_alerts_config()
    has_channel = bool(cfg.get("discord_webhook") or (cfg.get("telegram_bot_token") and cfg.get("telegram_chat_id")))
    can_send = bool(send_notifications and has_channel and (ignore_enabled_flag or cfg.get("enabled")))
    limits, fetched_keys, all_valid_ids, expected_keys, market_context = _compute_active_limits_with_meta(refresh=refresh)
    now_local = datetime.now()
    now_utc = datetime.now(timezone.utc).replace(tzinfo=None)
    now_str = now_local.strftime("%Y-%m-%d %H:%M:%S")
    now_utc_str = now_utc.strftime("%Y-%m-%d %H:%M:%S")

    with _ALERTS_LOCK:
        st = _load_state_unlocked()
        if st.get("strategy_version") != STRATEGY_VERSION:
            st["strategy_version"] = STRATEGY_VERSION
            st["tracker_schema"] = TRACKER_SCHEMA_VERSION
            st["initialized"] = False
            st["known_zones"] = {}
            st["active_trades"] = {}
            st["notified_pending"] = []
            st["ignored_trade_ids"] = []
            st["blocked_trade_ids"] = []
            st["permanently_deleted_zones"] = []
            st["pair_sl_cooldown_until"] = {}
            st["pending_digest_events"] = []
            st["near_notified"] = []
            st["activated_notified"] = []
            st["invalidated_notified"] = []
            st["expired_notified"] = []

        known: dict[str, dict] = st.setdefault("known_zones", {})
        placed: dict[str, dict] = st.setdefault("placed_zones", {})
        was_initialized = bool(st.get("initialized", False))
        has_enough_data = len(fetched_keys) >= max(1, len(expected_keys) // 2)

        active_ids = {lim["zone_id"] for lim in limits}
        valid_ids = active_ids | all_valid_ids
        limits_by_id = {lim["zone_id"]: lim for lim in limits}

        # Jednorázová migrace na automatický hlídač 4+1 aktivních obchodů (začíná čistě od 0/4 bez zpětných alertů)
        if st.get("tracker_schema") != TRACKER_SCHEMA_VERSION and (has_enough_data or not was_initialized):
            st["tracker_schema"] = TRACKER_SCHEMA_VERSION
            st["active_trades"] = {}
            st["blocked_trade_ids"] = []
            st["permanently_deleted_zones"] = []
            st["pair_sl_cooldown_until"] = {}
            st["pending_digest_events"] = []
            for old_z in list(known.keys()):
                if old_z not in valid_ids:
                    known.pop(old_z, None)
            ign_init = _dedup_ordered_ids(st.get("ignored_trade_ids", []))
            for lim in limits:
                if _is_trailing_mode(lim.get("mode")) and lim.get("donchian_state") == "active_trend":
                    ign_init = _append_notified_id(ign_init, lim["zone_id"])
            st["ignored_trade_ids"] = ign_init
            st["notified_pending"] = []
            was_initialized = False

        raw_active = st.get("active_trades")
        active_trades: dict[str, dict] = dict(raw_active) if isinstance(raw_active, dict) else {}
        notified_pending_list = _dedup_ordered_ids(st.get("notified_pending", []))
        notified_pending = set(notified_pending_list)
        ignored_list = _dedup_ordered_ids(st.get("ignored_trade_ids", []))
        ignored_ids = set(ignored_list)
        blocked_list = _dedup_ordered_ids(st.get("blocked_trade_ids", []))
        blocked_ids = set(blocked_list)
        perm_deleted_list = _dedup_ordered_ids(st.get("permanently_deleted_zones", []))
        perm_deleted_ids = set(perm_deleted_list)
        raw_cooldowns = st.get("pair_sl_cooldown_until")
        pair_sl_cooldown_until: dict[str, str] = dict(raw_cooldowns) if isinstance(raw_cooldowns, dict) else {}
        r_tracker = _normalize_r_tracker(st.get("r_tracker"))

        def _set_sl_cooldown(pair_key: str, exit_ref_utc: pd.Timestamp | datetime | None) -> None:
            if SAME_PAIR_SL_COOLDOWN_HOURS <= 0 or not pair_key:
                return
            base_ts = _parse_utc_ts(exit_ref_utc) if isinstance(exit_ref_utc, str) else (
                pd.Timestamp(exit_ref_utc) if exit_ref_utc is not None else pd.Timestamp(now_utc)
            )
            if base_ts is None:
                base_ts = pd.Timestamp(now_utc)
            if base_ts.tz is not None:
                base_ts = base_ts.tz_convert("UTC").tz_localize(None)
            until_ts = base_ts + pd.Timedelta(hours=float(SAME_PAIR_SL_COOLDOWN_HOURS))
            prev_ts = _parse_utc_ts(pair_sl_cooldown_until.get(pair_key))
            if prev_ts is None or until_ts > prev_ts:
                pair_sl_cooldown_until[pair_key] = until_ts.strftime("%Y-%m-%d %H:%M:%S")

        near_list = _dedup_ordered_ids(st.get("near_notified", []))
        act_list = _dedup_ordered_ids(st.get("activated_notified", []))
        inv_list = _dedup_ordered_ids(st.get("invalidated_notified", []))
        exp_list = _dedup_ordered_ids(st.get("expired_notified", []))
        near_notified = set(near_list)
        act_notified = set(act_list)
        inv_notified = set(inv_list)
        exp_notified = set(exp_list)
        terminal_notified = act_notified | inv_notified | exp_notified

        new_events: list[tuple[str, dict]] = []
        hit_max_now = False

        # ------------------------------------------------------------------
        # KROK 1: Zkontrolovat běžící aktivní obchody (TP / SL / XAU Trail)
        # ------------------------------------------------------------------
        ordered_active_ids = sorted(active_trades.keys(), key=lambda z: str(active_trades[z].get("opened_at") or ""))
        for zid in ordered_active_ids:
            tr = active_trades[zid]
            t_key = str(tr.get("key") or zid.split("|", 1)[0])
            if _is_trailing_mode(tr.get("mode")):
                tr_lim = limits_by_id.get(zid)
                tr_mode = str(tr.get("mode") or "")
                tr_fetched_tok = f"{t_key}|4H"
                min_move_step = 50.0 if tr_mode == "btc_squeeze" else 0.50
                if tr_lim is not None and tr_lim.get("donchian_state") == "active_trend":
                    raw_trail = float(tr_lim["trailing_sl"])
                    cur_trail = tr.get("trailing_sl")
                    if cur_trail is None:
                        cur_trail = tr.get("sl")
                    is_long = tr.get("direction") == "LONG"
                    if cur_trail is not None:
                        cur_trail_f = float(cur_trail)
                        # Trailing SL se smí posouvat výhradně příznivým směrem (nikdy zpět)
                        new_trail = max(cur_trail_f, raw_trail) if is_long else min(cur_trail_f, raw_trail)
                    else:
                        new_trail = raw_trail
                    prev_trail = tr.get("last_notified_trailing_sl")
                    if prev_trail is None:
                        prev_trail = cur_trail
                        if prev_trail is not None:
                            tr["last_notified_trailing_sl"] = float(prev_trail)
                    tr["sl"] = new_trail
                    tr["trailing_sl"] = new_trail
                    tr["open_r"] = tr_lim.get("open_r", tr.get("open_r", 0.0))
                    tr["price"] = tr_lim.get("price", tr.get("price"))
                    if was_initialized and prev_trail is not None:
                        prev_trail_f = float(prev_trail)
                        moved_fav = (new_trail >= prev_trail_f + min_move_step) if is_long else (new_trail <= prev_trail_f - min_move_step)
                        if moved_fav:
                            tr["last_notified_trailing_sl"] = new_trail
                            new_events.append(("trailing_update", {**tr, "prev_trailing_sl": prev_trail_f}))
                elif tr_fetched_tok in fetched_keys:
                    entry_f = float(tr.get("entry") or 0.0)
                    init_sl_f = float(tr.get("init_sl") if tr.get("init_sl") is not None else (tr.get("sl") or entry_f))
                    exit_sl_f = float(tr.get("trailing_sl") if tr.get("trailing_sl") is not None else init_sl_f)
                    risk_f = abs(entry_f - init_sl_f)
                    if risk_f > 0:
                        closed_r = ((exit_sl_f - entry_f) / risk_f) if tr.get("direction") == "LONG" else ((entry_f - exit_sl_f) / risk_f)
                    else:
                        closed_r = 0.0
                    active_trades.pop(zid, None)
                    known.pop(zid, None)
                    inv_list = _append_notified_id(inv_list, zid)
                    inv_notified.add(zid)
                    terminal_notified.add(zid)
                    closed_r_round = round(closed_r, 1)
                    if was_initialized:
                        _record_closed_trade_r(r_tracker, zid, tr, closed_r_round)
                    if was_initialized and cfg.get("notify_invalidated", True):
                        new_events.append(("stop_hit", {**tr, "closed_r": closed_r_round}))
            else:
                t_tf = str(tr.get("timeframe") or ("1D" if "|1D|" in zid else "4H"))
                mctx = market_context.get(f"{t_key}|{t_tf}") or market_context.get(t_key)
                if mctx is None:
                    continue
                ev = _evaluate_sd_trade_status(tr, mctx)
                tr["open_r"] = ev["open_r"]
                tr["price"] = round(ev["price"], int(tr.get("decimals", 5) or 5))
                if ev["closed"]:
                    active_trades.pop(zid, None)
                    known.pop(zid, None)
                    kind_close = "tp_hit" if ev["outcome"] == "tp_hit" else "sl_hit"
                    ev_payload = {**tr, "closed_r": ev["closed_r"]}
                    if kind_close == "sl_hit" and SAME_PAIR_SL_COOLDOWN_HOURS > 0:
                        _set_sl_cooldown(t_key, ev.get("exit_utc") or now_utc)
                        ev_payload["cooldown_hours"] = int(SAME_PAIR_SL_COOLDOWN_HOURS)
                    if was_initialized:
                        _record_closed_trade_r(r_tracker, zid, tr, float(ev["closed_r"]))
                        new_events.append((kind_close, ev_payload))

        # ------------------------------------------------------------------
        # KROK 2: Zpracovat zmizelé zóny + nový průraz XAUUSD (Aktivace vs. Zrušení)
        # ------------------------------------------------------------------
        candidate_activations: list[tuple[str, str, dict, dict | None]] = []
        non_activated_disappeared: list[tuple[str, dict, dict]] = []

        for zid in list(known.keys()):
            if zid in valid_ids or zid in active_trades:
                continue
            if "DONCHIAN_WAIT" in zid or "SQUEEZE_WAIT" in zid:
                known.pop(zid, None)
                continue
            if "DONCHIAN_ACTIVE" in zid or "SQUEEZE_ACTIVE" in zid:
                # Pokud byla v active_trades, uzavřel ji Krok 1; jinak šlo o ignorovaný/blokovaný trend
                known.pop(zid, None)
                continue
            if zid in terminal_notified or zid in perm_deleted_ids:
                known.pop(zid, None)
                notified_pending.discard(zid)
                continue

            if not was_initialized:
                known.pop(zid, None)
                notified_pending.discard(zid)
                continue

            kinfo = known[zid]
            z_key = str(kinfo.get("key") or zid.split("|", 1)[0])
            z_tf = str(kinfo.get("timeframe") or ("1D" if "|1D|" in zid else "4H"))
            fetched_token = f"{z_key}|{z_tf}"
            mctx = market_context.get(fetched_token)
            expired_now = _is_zone_expired(kinfo, now_utc, df=mctx["df"] if mctx else None)
            if (not expired_now) and (fetched_token not in fetched_keys):
                continue

            cls = _classify_disappeared_zone(zid, kinfo, mctx, now_utc)
            if cls["reason"] == "activated":
                hit_sort = str(cls.get("first_hit_utc") or now_utc_str)
                candidate_activations.append((hit_sort, zid, kinfo, cls))
            else:
                non_activated_disappeared.append((zid, kinfo, cls))

        # Nový XAUUSD 4H Donchian nebo BTCUSD 4H BB/KC Squeeze průraz
        btc_seeded_before = bool(st.get("btc_squeeze_seeded", False))
        for lim in limits:
            if _is_trailing_mode(lim.get("mode")) and lim.get("donchian_state") == "active_trend":
                xzid = lim["zone_id"]
                if xzid in active_trades or xzid in ignored_ids or xzid in blocked_ids:
                    continue
                is_stale_first_btc = (
                    lim.get("mode") == "btc_squeeze"
                    and (not btc_seeded_before)
                    and int(lim.get("bars_ago", 0) or 0) > 2
                )
                if (not was_initialized) or is_stale_first_btc:
                    ignored_list = _append_notified_id(ignored_list, xzid)
                    ignored_ids.add(xzid)
                else:
                    hit_sort = str(lim.get("created_at") or now_utc_str)
                    candidate_activations.append((hit_sort, xzid, lim, None))
        if "BTCUSD|4H" in fetched_keys:
            st["btc_squeeze_seeded"] = True

        candidate_activations.sort(key=lambda x: x[0])

        for hit_sort, zid, cinfo, cls in candidate_activations:
            c_key = str(cinfo.get("key") or zid.split("|", 1)[0])
            c_mode = str(cinfo.get("mode") or "")
            is_dc = _is_trailing_mode(c_mode)
            active_keys_now = {str(t.get("key") or "") for t in active_trades.values()}
            sd_active_now, has_xau_now, has_btc_now = _active_slot_counts(active_trades.values())
            hit_ts_now = _parse_utc_ts(hit_sort) or pd.Timestamp(now_utc)
            in_sl_cd = (not is_dc) and _is_pair_in_sl_cooldown(c_key, pair_sl_cooldown_until, hit_ts_now)[0]

            if c_mode == "xau_donchian" and XAU_SEPARATE_SLOT:
                can_open = not has_xau_now
            elif c_mode == "btc_squeeze" and BTC_SEPARATE_SLOT:
                can_open = not has_btc_now
            else:
                can_open = (
                    sd_active_now < MAX_CONCURRENT_POSITIONS
                    and not (SAME_PAIR_LOCK and c_key in active_keys_now)
                    and not in_sl_cd
                    and zid not in perm_deleted_ids
                )
            notified_pending.discard(zid)

            if not can_open:
                blocked_list = _append_notified_id(blocked_list, zid)
                blocked_ids.add(zid)
                if not is_dc:
                    known.pop(zid, None)
                continue

            act_list = _append_notified_id(act_list, zid)
            act_notified.add(zid)
            terminal_notified.add(zid)

            # Pokud S&D obchod ve stejném kontrolním okně rovnou zasáhl i SL nebo TP, slot hned zase uvolnit
            if (not is_dc) and cls is not None and (cls.get("sl_touched") or cls.get("tp_touched")):
                known.pop(zid, None)
                pm_act = {k: float(v["price"]) for k, v in market_context.items() if "|" not in k and isinstance(v, dict) and v.get("price") is not None}
                el_a, er_a = _estimate_ftmo_lot(c_key, cinfo.get("entry"), cinfo.get("sl"), price_map=pm_act)
                tp_r_act = _trade_tp_r(cinfo)
                item_act = {"zone_id": zid, **cinfo, "tp_r": tp_r_act, "est_lots": el_a, "est_lot_risk_usd": er_a}
                if cls.get("sl_touched") and SAME_PAIR_SL_COOLDOWN_HOURS > 0:
                    _set_sl_cooldown(c_key, hit_ts_now)
                _record_closed_trade_r(r_tracker, zid, item_act, -1.0 if cls.get("sl_touched") else tp_r_act)
                if cfg.get("notify_activated", True):
                    new_events.append(("activated", item_act))
                    if cls.get("sl_touched"):
                        sl_ev = {**item_act, "closed_r": -1.0}
                        if SAME_PAIR_SL_COOLDOWN_HOURS > 0:
                            sl_ev["cooldown_hours"] = int(SAME_PAIR_SL_COOLDOWN_HOURS)
                        new_events.append(("sl_hit", sl_ev))
                    else:
                        new_events.append(("tp_hit", {**item_act, "closed_r": tp_r_act}))
                continue

            # Otevřít nový aktivní obchod (FX+US 1/4..4/4 nebo samostatný XAUUSD / BTCUSD slot)
            direction = _infer_zone_direction(zid, cinfo) or "LONG"
            if is_dc:
                active_trades[zid] = {
                    "zone_id": zid,
                    "key": c_key,
                    "mode": c_mode,
                    "timeframe": "4H",
                    "strategy_label": cinfo.get("strategy_label", "4H BB/KC Squeeze" if c_mode == "btc_squeeze" else "4H Donchian 30/15"),
                    "direction": direction,
                    "order_type": cinfo.get("order_type", f"ACTIVE {direction}"),
                    "entry": float(cinfo["entry"]),
                    "init_sl": float(cinfo.get("distal") if cinfo.get("distal") is not None else cinfo["sl"]),
                    "sl": float(cinfo["sl"]),
                    "trailing_sl": float(cinfo.get("trailing_sl") if cinfo.get("trailing_sl") is not None else cinfo["sl"]),
                    "last_notified_trailing_sl": float(cinfo.get("trailing_sl") if cinfo.get("trailing_sl") is not None else cinfo["sl"]),
                    "tp": None,
                    "open_r": float(cinfo.get("open_r", 0.0) or 0.0),
                    "price": float(cinfo.get("price") or cinfo["entry"]),
                    "decimals": int(cinfo.get("decimals", 2) or 2),
                    "opened_at": now_str,
                    "opened_at_utc": now_utc_str,
                    "entry_hit_utc": hit_sort,
                }
                if cfg.get("notify_new_zone", True) or cfg.get("notify_activated", True):
                    new_events.append(("new", cinfo))
            else:
                known.pop(zid, None)
                t_tf = str(cinfo.get("timeframe") or ("1D" if "|1D|" in zid else "4H"))
                mctx = market_context.get(f"{c_key}|{t_tf}") or market_context.get(c_key)
                cp_now = float(mctx["price"]) if (mctx and mctx.get("price") is not None) else float(cinfo["entry"])
                entry_f = float(cinfo["entry"])
                sl_f = float(cinfo["sl"])
                risk_f = abs(entry_f - sl_f)
                init_r = round(((cp_now - entry_f) / risk_f) if direction == "LONG" else ((entry_f - cp_now) / risk_f), 2) if risk_f > 0 else 0.0
                active_trades[zid] = {
                    "zone_id": zid,
                    "key": c_key,
                    "mode": cinfo.get("mode", "fx_1d_sd"),
                    "timeframe": t_tf,
                    "strategy_label": cinfo.get("strategy_label", t_tf),
                    "direction": direction,
                    "order_type": cinfo.get("order_type", "BUY LIMIT" if direction == "LONG" else "SELL LIMIT"),
                    "entry": entry_f,
                    "init_sl": sl_f,
                    "sl": sl_f,
                    "trailing_sl": None,
                    "tp": float(cinfo["tp"]) if cinfo.get("tp") is not None else None,
                    "open_r": init_r,
                    "price": round(cp_now, int(cinfo.get("decimals", 5) or 5)),
                    "decimals": int(cinfo.get("decimals", 5) or 5),
                    "opened_at": now_str,
                    "opened_at_utc": now_utc_str,
                    "entry_hit_utc": hit_sort,
                }
                if cfg.get("notify_activated", True):
                    pm_act = {k: float(v["price"]) for k, v in market_context.items() if "|" not in k and isinstance(v, dict) and v.get("price") is not None}
                    el_a, er_a = _estimate_ftmo_lot(c_key, entry_f, sl_f, price_map=pm_act)
                    new_events.append(("activated", {"zone_id": zid, **cinfo, "est_lots": el_a, "est_lot_risk_usd": er_a}))

            sd_after_open, _, _ = _active_slot_counts(active_trades.values())

            # Pravidlo kolize: pro FX+US trvale smazat jen zóny B [Entry..SL] zasahující do [SL..TP] aktivního A
            if (not is_dc) and SAME_PAIR_LOCK:
                opened_tr = active_trades[zid]
                candidate_other_ids = (set(known.keys()) | set(limits_by_id.keys()) | set(notified_pending)) - {zid}
                for ozid in list(candidate_other_ids):
                    if ozid in active_trades or ozid in perm_deleted_ids or "DONCHIAN" in ozid or "SQUEEZE" in ozid:
                        continue
                    okinfo = limits_by_id.get(ozid) or known.get(ozid) or {}
                    if not _zone_conflicts_with_trade(okinfo, opened_tr):
                        continue
                    was_notified_other = ozid in notified_pending
                    notified_pending.discard(ozid)
                    known.pop(ozid, None)
                    perm_deleted_list = _append_notified_id(perm_deleted_list, ozid)
                    perm_deleted_ids.add(ozid)
                    blocked_list = _append_notified_id(blocked_list, ozid)
                    blocked_ids.add(ozid)
                    inv_list = _append_notified_id(inv_list, ozid)
                    inv_notified.add(ozid)
                    terminal_notified.add(ozid)
                    if was_notified_other and sd_after_open < MAX_CONCURRENT_POSITIONS:
                        new_events.append(("locked", {"zone_id": ozid, "key": c_key, **okinfo}))

            # Dosáhli jsme stropu 4/4 pro FX+US -> smazat zbylé čekající S&D limity v MT5 a ztišit do uvolnění slotu
            if (not is_dc) and sd_after_open >= MAX_CONCURRENT_POSITIONS:
                hit_max_now = True
                notified_pending.clear()
                for kzid, kdata in known.items():
                    if "DONCHIAN" not in kzid and "SQUEEZE" not in kzid and kzid not in active_trades:
                        kdata["new_alert_sent"] = False

        # Expirace a zneplatnění – posílat Delete Limit POUZE na limity, které byly skutečně ohlášeny skupině
        sd_cnt_pre_inv, _, _ = _active_slot_counts(active_trades.values())
        for zid, kinfo, cls in non_activated_disappeared:
            known.pop(zid, None)
            was_notified_to_group = zid in notified_pending
            notified_pending.discard(zid)
            reason = cls["reason"]
            if reason == "expired":
                exp_list = _append_notified_id(exp_list, zid)
                exp_notified.add(zid)
            else:
                inv_list = _append_notified_id(inv_list, zid)
                inv_notified.add(zid)
            terminal_notified.add(zid)

            if (
                was_initialized
                and was_notified_to_group
                and (not hit_max_now)
                and sd_cnt_pre_inv < MAX_CONCURRENT_POSITIONS
            ):
                item_ev = {"zone_id": zid, "reason": reason, "detail": cls["detail"], **kinfo}
                if reason == "expired" and cfg.get("notify_expired", True):
                    new_events.append(("expired", item_ev))
                elif reason != "expired" and cfg.get("notify_invalidated", True):
                    new_events.append(("invalidated", item_ev))

        # ------------------------------------------------------------------
        # KROK 3: Lokální Web UI box pro ručně označené limity (placed_zones)
        # ------------------------------------------------------------------
        stale_placed = []
        for zid, pinfo in placed.items():
            if zid in valid_ids:
                continue
            meta = {**known.get(zid, {}), **pinfo}
            z_key = str(meta.get("key") or zid.split("|", 1)[0])
            z_tf = str(meta.get("timeframe") or ("1D" if "|1D|" in zid else "4H"))
            fetched_token = f"{z_key}|{z_tf}"
            mctx = market_context.get(fetched_token)
            expired_now = (
                _is_zone_expired(meta, now_utc, df=mctx["df"] if mctx else None)
                if not _is_trailing_mode(meta.get("mode"))
                else False
            )
            if (zid not in terminal_notified) and (not expired_now) and (fetched_token not in fetched_keys):
                continue
            cls = _classify_disappeared_zone(zid, meta, mctx, now_utc)
            if zid in act_notified or zid in active_trades:
                reason, detail, sl_t = "activated", "entry_hit", False
            elif zid in exp_notified:
                reason, detail, sl_t = "expired", "expired", False
            elif zid in inv_notified:
                reason, detail, sl_t = "invalidated", "no_longer_valid", False
            else:
                reason, detail, sl_t = cls["reason"], cls["detail"], bool(cls["sl_touched"])
            stale_placed.append({
                "zone_id": zid,
                "reason": reason,
                "detail": detail,
                "sl_touched": sl_t,
                **meta,
            })

        # ------------------------------------------------------------------
        # KROK 4: Aktuální platné limity & nové notifikace (jen když < 4/4 a bez same-pair zámku)
        # ------------------------------------------------------------------
        active_by_key: dict[str, list[str]] = {}
        active_by_group: dict[str, list[str]] = {}
        for azid, atr in active_trades.items():
            akey = str(atr.get("key") or "")
            albl = str(atr.get("strategy_label") or atr.get("timeframe") or "")
            if akey:
                active_by_key.setdefault(akey, []).append(f"{albl} ACTIVE".strip())
                g = CORR_GROUPS.get(akey)
                if g:
                    active_by_group.setdefault(g, []).append(akey)

        for pzid, pinfo in placed.items():
            if pzid in valid_ids and pzid not in active_trades:
                pkey = str(pinfo.get("key") or known.get(pzid, {}).get("key") or pzid.split("|", 1)[0])
                plbl = str(pinfo.get("strategy_label") or known.get(pzid, {}).get("strategy_label") or ("1D S&D" if "|1D|" in pzid else "4H"))
                if pkey:
                    active_by_key.setdefault(pkey, []).append(plbl)

        # Vyčistit vypršelé 4h SL cooldowny
        now_utc_ts = pd.Timestamp(now_utc)
        pair_sl_cooldown_until = {
            pk: ts_s
            for pk, ts_s in pair_sl_cooldown_until.items()
            if (_parse_utc_ts(ts_s) is not None and _parse_utc_ts(ts_s) > now_utc_ts)
        }

        # Proaktivně trvale smazat jakoukoli nově vzniklou S&D zónu, jejíž [Entry..SL] zasahuje do [SL..TP] běžícího obchodu na stejném páru
        if SAME_PAIR_LOCK and active_trades:
            active_list_now = list(active_trades.values())
            for lim in limits:
                lzid = lim["zone_id"]
                if _is_trailing_mode(lim.get("mode")) or lzid in active_trades or lzid in perm_deleted_ids:
                    continue
                if any(_zone_conflicts_with_trade(lim, tr) for tr in active_list_now):
                    was_notified_lim = lzid in notified_pending
                    notified_pending.discard(lzid)
                    known.pop(lzid, None)
                    perm_deleted_list = _append_notified_id(perm_deleted_list, lzid)
                    perm_deleted_ids.add(lzid)
                    blocked_list = _append_notified_id(blocked_list, lzid)
                    blocked_ids.add(lzid)
                    inv_list = _append_notified_id(inv_list, lzid)
                    inv_notified.add(lzid)
                    terminal_notified.add(lzid)
                    sd_tmp_cnt, _, _ = _active_slot_counts(active_trades.values())
                    if was_initialized and was_notified_lim and sd_tmp_cnt < MAX_CONCURRENT_POSITIONS:
                        new_events.append(("locked", {"zone_id": lzid, **lim}))

        # Trvale smazané zóny odebrat z aktuálního seznamu platných limitů
        limits = [lim for lim in limits if lim["zone_id"] not in perm_deleted_ids]

        sd_active_now, has_xau_now, has_btc_now = _active_slot_counts(active_trades.values())
        at_max_cap = sd_active_now >= MAX_CONCURRENT_POSITIONS
        active_trade_list = list(active_trades.values())
        max_alert_atr = float(cfg.get("max_alert_atr", MAX_ALERT_ATR_DISTANCE) or MAX_ALERT_ATR_DISTANCE)

        for lim in limits:
            zid = lim["zone_id"]
            is_dc = _is_trailing_mode(lim.get("mode"))
            lim["is_placed"] = (zid in placed) or (zid in active_trades)
            lim["is_active_trade"] = zid in active_trades
            grp = lim.get("corr_group")
            corr_conflicts = (
                [k for k in active_by_group.get(grp, []) if k != lim["key"]]
                if (CORR_GROUP_LOCK and grp) else []
            )
            in_sl_cd, cd_until_s = (
                _is_pair_in_sl_cooldown(lim["key"], pair_sl_cooldown_until, now_utc_ts)
                if not is_dc else (False, None)
            )
            same_pair_conflicts = (
                [
                    str(t.get("strategy_label") or t.get("timeframe") or "ACTIVE")
                    for t in active_trade_list
                    if t.get("key") == lim["key"] and _zone_conflicts_with_trade(lim, t)
                ]
                if (SAME_PAIR_LOCK and not is_dc and not lim["is_active_trade"]) else []
            )
            lim["corr_conflict_with"] = sorted(set(corr_conflicts))
            lim["same_pair_conflict_with"] = sorted(set(same_pair_conflicts))
            lim["sl_cooldown_until"] = cd_until_s
            lim["max_pos_reached"] = (not is_dc) and (not lim["is_active_trade"]) and at_max_cap

            snap = {
                "key": lim["key"],
                "mode": lim["mode"],
                "timeframe": lim.get("timeframe", "4H"),
                "strategy_label": lim.get("strategy_label", ""),
                "order_type": lim["order_type"],
                "direction": lim.get("direction"),
                "entry": lim["entry"],
                "sl": lim["sl"],
                "trailing_sl": lim.get("trailing_sl"),
                "tp": lim.get("tp"),
                "decimals": lim["decimals"],
                "created_at": lim.get("created_at"),
                "expires_at": lim.get("expires_at"),
                "max_age_days": lim.get("max_age_days"),
            }

            suppress = bool(lim.get("suppress_new_alert"))
            within_reach = bool(lim["is_fresh_24h"] or float(lim.get("distance_atr", 99.0)) <= max_alert_atr)

            if not was_initialized:
                prev_sent = bool(zid in known and known[zid].get("new_alert_sent", False))
                init_sent = bool(suppress or is_dc or prev_sent or within_reach)
                known[zid] = {
                    "first_seen": known.get(zid, {}).get("first_seen", now_str),
                    "acked": True,
                    "new_alert_sent": init_sent,
                    "last_notified_trailing_sl": lim.get("trailing_sl"),
                    **snap,
                }
                if init_sent and (not suppress) and (not is_dc):
                    notified_pending.add(zid)
                lim["is_new"] = bool(lim["is_fresh_24h"] and not lim["is_placed"] and not suppress)
                continue

            if zid not in known:
                known[zid] = {
                    "first_seen": now_str,
                    "acked": suppress or is_dc,
                    "new_alert_sent": suppress or is_dc,
                    "last_notified_trailing_sl": lim.get("trailing_sl"),
                    **snap,
                }
            else:
                known[zid].update(snap)

            lim["is_new"] = (not known[zid].get("acked", False)) and (not lim["is_placed"]) and (not suppress)
            if is_dc or suppress:
                continue

            pair_blocked_for_alert = bool(same_pair_conflicts or in_sl_cd)

            if (
                (not at_max_cap)
                and (not pair_blocked_for_alert)
                and within_reach
                and (not known[zid].get("new_alert_sent", False))
            ):
                known[zid]["new_alert_sent"] = True
                notified_pending.add(zid)
                if cfg.get("notify_new_zone", True):
                    new_events.append(("new", lim))

            if (
                (not at_max_cap)
                and (not pair_blocked_for_alert)
                and cfg.get("notify_near_zone")
                and lim["distance_atr"] <= float(cfg.get("near_atr_threshold", 0.8))
                and zid not in near_notified
            ):
                near_list = _append_notified_id(near_list, zid)
                near_notified.add(zid)
                new_events.append(("near", lim))

        if len(known) > 350:
            dead_ids = [old_id for old_id in known if old_id not in valid_ids and old_id not in placed and old_id not in active_trades]
            dead_ids.sort(key=lambda oid: str(known[oid].get("first_seen", "")))
            for old_id in dead_ids:
                known.pop(old_id, None)
                if len(known) <= 240:
                    break

        queued_raw = st.get("pending_digest_events")
        queued_events: list[tuple[str, dict]] = []
        if isinstance(queued_raw, list):
            for entry in queued_raw:
                if isinstance(entry, (list, tuple)) and len(entry) == 2 and isinstance(entry[1], dict):
                    queued_events.append((str(entry[0]), dict(entry[1])))

        all_events_to_send = queued_events + new_events
        sd_active_count_now, has_xau_active_now, has_btc_active_now = _active_slot_counts(active_trades.values())
        active_count_now = sd_active_count_now
        total_active_count_now = len(active_trades)
        active_trades_list = sorted(active_trades.values(), key=lambda t: str(t.get("opened_at") or ""))

        if not can_send:
            if has_channel and (not send_notifications) and all_events_to_send:
                st["pending_digest_events"] = [[k, v] for k, v in all_events_to_send[-25:]]
            else:
                st["pending_digest_events"] = []
        else:
            st["pending_digest_events"] = [[k, v] for k, v in all_events_to_send[-25:]]

        if was_initialized or has_enough_data:
            st["initialized"] = True
        st["active_trades"] = active_trades
        st["notified_pending"] = [z for z in _dedup_ordered_ids(list(notified_pending)) if z in valid_ids and z not in perm_deleted_ids]
        st["ignored_trade_ids"] = ignored_list[-100:]
        st["blocked_trade_ids"] = blocked_list[-200:]
        st["permanently_deleted_zones"] = perm_deleted_list[-500:]
        st["pair_sl_cooldown_until"] = pair_sl_cooldown_until
        st["r_tracker"] = r_tracker
        st["near_notified"] = near_list[-500:]
        st["activated_notified"] = act_list[-500:]
        st["invalidated_notified"] = inv_list[-500:]
        st["expired_notified"] = exp_list[-500:]
        st["last_check"] = now_str
        _save_state_unlocked(st)

    sent_events = []
    err_msgs = []
    if can_send and all_events_to_send:
        batches = _build_digest_batches(
            events=all_events_to_send,
            active_count=active_count_now,
            max_pos=MAX_CONCURRENT_POSITIONS,
            hit_max_now=hit_max_now,
            xau_active=has_xau_active_now,
        )
        all_batches_delivered = True
        for b_idx, batch in enumerate(batches):
            res = dispatch_alert(
                cfg,
                batch["kind"],
                batch["title"],
                batch["plain"],
                batch["tg_html"],
                color=batch["color"],
            )
            if res["channels"]:
                sent_events.append({
                    "ts": now_str,
                    "type": batch["kind"],
                    "title": batch["titles_summary"],
                    "channels": res["channels"],
                })
            else:
                all_batches_delivered = False
            if res["errors"]:
                err_msgs.extend(res["errors"])
            if b_idx < len(batches) - 1:
                time.sleep(0.45)

        with _ALERTS_LOCK:
            st = _load_state_unlocked()
            if all_batches_delivered:
                st["pending_digest_events"] = []
            if sent_events:
                st["last_alert"] = now_str
                hist = st.get("history", [])
                st["history"] = (sent_events + hist)[:20]
            if err_msgs:
                st["last_error"] = " | ".join(err_msgs)
            elif sent_events:
                st["last_error"] = None
            _save_state_unlocked(st)

    with _ALERTS_LOCK:
        st = _load_state_unlocked()
        alerts_status = {
            "enabled": bool(cfg.get("enabled")),
            "interval_minutes": int(cfg.get("interval_minutes", 15)),
            "has_discord": bool(cfg.get("discord_webhook")),
            "has_telegram": bool(cfg.get("telegram_bot_token") and cfg.get("telegram_chat_id")),
            "last_check": st.get("last_check"),
            "last_alert": st.get("last_alert"),
            "last_error": st.get("last_error"),
            "history": st.get("history", [])[:8],
            "strategy_version": STRATEGY_VERSION,
        }

    summary = {
        "total": len(limits),
        "count_4h": sum(1 for x in limits if x.get("timeframe") == "4H"),
        "count_1d": sum(1 for x in limits if x.get("timeframe") == "1D"),
        "new_count": sum(1 for x in limits if x["is_new"]),
        "unplaced_count": sum(1 for x in limits if not x["is_placed"]),
        "near_count": sum(1 for x in limits if x["near_zone"]),
        "active_trades_count": active_count_now,
        "xau_active_count": 1 if has_xau_active_now else 0,
        "btc_active_count": 1 if has_btc_active_now else 0,
        "total_active_trades_count": total_active_count_now,
        "placed_count": active_count_now,
        "max_positions": MAX_CONCURRENT_POSITIONS,
        "xau_separate_slot": XAU_SEPARATE_SLOT,
        "btc_separate_slot": BTC_SEPARATE_SLOT,
        "sl_cooldown_hours": SAME_PAIR_SL_COOLDOWN_HOURS,
        "risk_usd": RECOMMENDED_RISK_USD,
        "stale_count": len(stale_placed),
    }

    return {
        "limits": limits,
        "active_trades": active_trades_list,
        "stale_placed": stale_placed,
        "summary": summary,
        "alerts_status": alerts_status,
        "alerts_sent_now": len(sent_events),
        "delivery_errors": err_msgs,
        "fetched_count": len(fetched_keys),
        "expected_count": len(expected_keys),
        "missing_feeds": sorted(expected_keys - fetched_keys),
    }


def _alert_watcher_loop():
    last_run_mono = 0.0
    # Krátká pauza po startu serveru, aby nebrzdil první načtení stránky
    _WATCHER_STOP.wait(8.0)
    while not _WATCHER_STOP.is_set():
        cfg = load_alerts_config()
        has_channel = bool(cfg.get("discord_webhook") or (cfg.get("telegram_bot_token") and cfg.get("telegram_chat_id")))
        interval_sec = max(300, int(cfg.get("interval_minutes", 15)) * 60)
        now = time.monotonic()

        if cfg.get("enabled") and has_channel and (now - last_run_mono >= interval_sec):
            last_run_mono = now
            try:
                sync_limits_and_alerts(refresh=True, send_notifications=True)
            except Exception as e:
                with _ALERTS_LOCK:
                    st = _load_state_unlocked()
                    st["last_error"] = f"Watcher chyba: {e}"
                    _save_state_unlocked(st)

        _WATCHER_WAKE.wait(timeout=30.0)
        _WATCHER_WAKE.clear()


class PlaceLimitRequest(BaseModel):
    zone_id: str
    placed: bool
    key: str = ""
    mode: str = ""
    timeframe: str = ""
    strategy_label: str = ""
    order_type: str = ""
    entry: float | None = None
    sl: float | None = None
    tp: float | None = None
    decimals: int = 5
    unit: str = "pipů"
    created_at: str | None = None
    expires_at: str | None = None
    max_age_days: int | None = None


class AlertsConfigRequest(BaseModel):
    enabled: bool = False
    interval_minutes: int = 15
    notify_new_zone: bool = True
    notify_near_zone: bool = False
    near_atr_threshold: float = 0.8
    max_alert_atr: float = MAX_ALERT_ATR_DISTANCE
    notify_activated: bool = True
    notify_invalidated: bool = True
    notify_expired: bool = True
    discord_webhook: str = ""
    telegram_bot_token: str = ""
    telegram_chat_id: str = ""


class CloseTradeRequest(BaseModel):
    zone_id: str


class TelegramDetectRequest(BaseModel):
    bot_token: str


@app.get("/api/limits")
def api_get_limits(refresh: bool = Query(False)):
    return sync_limits_and_alerts(refresh=refresh, send_notifications=False)


@app.post("/api/limits/place")
def api_place_limit(req: PlaceLimitRequest):
    now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    with _ALERTS_LOCK:
        st = _load_state_unlocked()
        placed = st.setdefault("placed_zones", {})
        known = st.setdefault("known_zones", {})
        if req.placed:
            placed[req.zone_id] = {
                "placed_at": now_str,
                "key": req.key,
                "mode": req.mode,
                "timeframe": req.timeframe,
                "strategy_label": req.strategy_label,
                "order_type": req.order_type,
                "entry": req.entry,
                "sl": req.sl,
                "tp": req.tp,
                "decimals": req.decimals,
                "unit": req.unit,
                "created_at": req.created_at,
                "expires_at": req.expires_at,
                "max_age_days": req.max_age_days,
            }
            if req.zone_id in known:
                known[req.zone_id]["acked"] = True
        else:
            placed.pop(req.zone_id, None)
        _save_state_unlocked(st)
    return {"ok": True, "zone_id": req.zone_id, "placed": req.placed}


@app.post("/api/limits/ack-all")
def api_ack_all_limits():
    with _ALERTS_LOCK:
        st = _load_state_unlocked()
        for info in st.setdefault("known_zones", {}).values():
            info["acked"] = True
        _save_state_unlocked(st)
    return {"ok": True}


@app.post("/api/trades/close")
def api_close_active_trade(req: CloseTradeRequest):
    with _ALERTS_LOCK:
        st = _load_state_unlocked()
        active_trades = st.setdefault("active_trades", {})
        removed = active_trades.pop(req.zone_id, None)
        if "DONCHIAN_ACTIVE" in req.zone_id or "SQUEEZE_ACTIVE" in req.zone_id:
            st["ignored_trade_ids"] = _append_notified_id(st.get("ignored_trade_ids", []), req.zone_id)
        _save_state_unlocked(st)
    return {"ok": True, "zone_id": req.zone_id, "closed": removed is not None}


@app.get("/api/alerts/config")
def api_get_alerts_config():
    cfg = load_alerts_config()
    with _ALERTS_LOCK:
        st = _load_state_unlocked()
    return {
        "config": cfg,
        "status": {
            "last_check": st.get("last_check"),
            "last_alert": st.get("last_alert"),
            "last_error": st.get("last_error"),
            "history": st.get("history", [])[:10],
        },
    }


@app.post("/api/alerts/config")
def api_save_alerts_config(req: AlertsConfigRequest):
    cfg = save_alerts_config(req.model_dump())
    return {"ok": True, "config": cfg}


@app.post("/api/alerts/test")
def api_test_alerts(req: AlertsConfigRequest | None = None):
    cfg = save_alerts_config(req.model_dump()) if req is not None else load_alerts_config()
    if not cfg.get("discord_webhook") and not (cfg.get("telegram_bot_token") and cfg.get("telegram_chat_id")):
        raise HTTPException(status_code=400, detail="Vyplň nejdřív Discord Webhook URL nebo Telegram Bot Token + Chat ID.")

    title = "✅ Test upozornění – Local Market Toolset (P4 Hybrid · C1)"
    plain = [
        "Napojení funguje! Sleduji strategii **P4 Aktivní 4H + 1D Hybrid (C1)** (20 FX 1D S&D + 7 FX 4H FVG+BOS + XAUUSD 4H Donchian 30/15 + US100 4H Vol 1.2× S&D).",
        f"• **FTMO $10k Risk Guard (C1):** `${RECOMMENDED_RISK_USD}` (0,5 %) · Max. **{MAX_CONCURRENT_POSITIONS} aktivní pozice** · Same-pair zámek (1D/4H) · Kor. zámek OFF",
    ]
    tg_html = (
        "<b>✅ Test upozornění – Local Market Toolset (P4 Hybrid · C1)</b>\n"
        "Napojení funguje! Sleduji <b>20 FX (1D S&amp;D)</b> + <b>7 FX (4H FVG+BOS)</b> + <b>XAUUSD (4H Donchian 30/15)</b> + <b>US100 (4H Vol 1.2× S&amp;D)</b>.\n"
        f"Risk Guard (C1): <code>${RECOMMENDED_RISK_USD}</code> (0,5 %) · Max <b>{MAX_CONCURRENT_POSITIONS} aktivní pozice</b> · Same-pair zámek."
    )
    res = dispatch_alert(cfg, "test", title, plain, tg_html, color=0x10B981)
    now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    with _ALERTS_LOCK:
        st = _load_state_unlocked()
        if res["channels"]:
            st["last_alert"] = now_str
            st["last_error"] = None
            st["history"] = ([{"ts": now_str, "type": "test", "title": title, "channels": res["channels"]}] + st.get("history", []))[:20]
        elif res["errors"]:
            st["last_error"] = " | ".join(res["errors"])
        _save_state_unlocked(st)
    return {"ok": bool(res["channels"]) and not res["errors"], **res}


@app.post("/api/alerts/check-now")
def api_check_alerts_now():
    cfg = load_alerts_config()
    if not cfg.get("discord_webhook") and not (cfg.get("telegram_bot_token") and cfg.get("telegram_chat_id")):
        raise HTTPException(
            status_code=400,
            detail="Nejdřív vyplň a ulož Discord Webhook URL nebo Telegram Bot Token + Chat ID.",
        )
    return sync_limits_and_alerts(refresh=True, send_notifications=True, ignore_enabled_flag=True)


@app.post("/api/alerts/telegram-detect-chat")
def api_telegram_detect_chat(req: TelegramDetectRequest):
    token = req.bot_token.strip()
    if not token:
        raise HTTPException(status_code=400, detail="Zadej nejdřív Telegram Bot Token od @BotFather.")
    url = f"https://api.telegram.org/bot{token}/getUpdates"
    req_http = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 (LocalMarketToolset/1.0)"})
    try:
        with urllib.request.urlopen(req_http, timeout=10) as resp:
            data = json.loads(resp.read().decode("utf-8"))
    except Exception as e:
        raise HTTPException(status_code=502, detail=f"Nepodařilo se spojit s Telegramem: {e}")

    if not data.get("ok"):
        raise HTTPException(status_code=400, detail=data.get("description", "Neplatný Bot Token."))

    results = data.get("result", [])
    for upd in reversed(results):
        msg = upd.get("message") or upd.get("edited_message") or upd.get("channel_post")
        if msg and msg.get("chat", {}).get("id") is not None:
            chat = msg["chat"]
            return {
                "ok": True,
                "chat_id": str(chat["id"]),
                "label": chat.get("username") or chat.get("first_name") or chat.get("title") or "Chat nalezen",
            }
    raise HTTPException(
        status_code=404,
        detail="Zatím žádná zpráva. Otevři svého bota v Telegramu, napiš mu /start a klikni znovu na Zjistit Chat ID.",
    )
