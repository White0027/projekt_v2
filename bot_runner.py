"""
Standalone 24/7 spouštěč alertů pro GitHub Actions (Discord / Telegram).
Používá úplně stejnou strategii P4 Hybrid (expirace 50 d. pro 4H / 180 d. pro 1D) jako main.py,
ale tajné klíče čte bezpečně z proměnných prostředí (GitHub Secrets)
a svůj stav ukládá odděleně do bot_state.json.
"""

import copy
import html
import json
import os
import sys
import tempfile
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(BASE_DIR))

import main  # noqa: E402


def _env_bool(name: str, default: bool) -> bool:
    val = os.getenv(name)
    if val is None or val.strip() == "":
        return default
    return val.strip().lower() in {"1", "true", "yes", "on", "ano"}


def _meaningful_state_fingerprint(raw_state: dict | None) -> str | None:
    """Otisk stavu bez volatilních 5m časových razítek a plovoucího R, aby 5m cron nespamoval prázdné git commity."""
    if not isinstance(raw_state, dict):
        return None
    st = copy.deepcopy(raw_state)
    st.pop("last_check", None)
    pin = st.get("pinned_dashboard")
    if isinstance(pin, dict):
        pin.pop("updated_at", None)
    act = st.get("active_trades")
    if isinstance(act, dict):
        for tr in act.values():
            if isinstance(tr, dict):
                tr.pop("open_r", None)
                tr.pop("price", None)
    kn = st.get("known_zones")
    if isinstance(kn, dict):
        for zid, kinfo in kn.items():
            if ("DONCHIAN_WAIT" in str(zid) or "SQUEEZE_WAIT" in str(zid)) and isinstance(kinfo, dict):
                kinfo.pop("sl", None)
    return json.dumps(st, sort_keys=True, ensure_ascii=False)


def run_once() -> int:
    discord_webhook = os.getenv("DISCORD_WEBHOOK", "").strip()
    tg_token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
    tg_chat_id = os.getenv("TELEGRAM_CHAT_ID", "").strip()
    dry_run = _env_bool("DRY_RUN", False)

    has_channel = bool(discord_webhook or (tg_token and tg_chat_id))
    if not has_channel and not dry_run:
        print(
            "CHYBA: Nejsou nastaveny žádné GitHub Secrets!\n"
            "Přidej v GitHub repozitáři (Settings -> Secrets and variables -> Actions)\n"
            "buď DISCORD_WEBHOOK, nebo TELEGRAM_BOT_TOKEN + TELEGRAM_CHAT_ID."
        )
        return 1

    state_path = BASE_DIR / os.getenv("BOT_STATE_FILE", "bot_state.json")
    was_initialized = False
    orig_bytes: bytes | None = None
    orig_fp: str | None = None
    if state_path.exists():
        try:
            orig_bytes = state_path.read_bytes()
            st_raw = json.loads(orig_bytes.decode("utf-8"))
            orig_fp = _meaningful_state_fingerprint(st_raw)
            was_initialized = bool(st_raw.get("initialized", False)) and (st_raw.get("strategy_version") == main.STRATEGY_VERSION)
        except Exception:
            was_initialized = False

    # Dočasný config v tmp (nikdy nezapisuje secrets do repozitáře)
    with tempfile.TemporaryDirectory() as tmpd:
        cfg_path = Path(tmpd) / "cloud_alerts_config.json"
        cfg = {
            "enabled": True,
            "notify_new_zone": _env_bool("NOTIFY_NEW_ZONE", True),
            "notify_near_zone": _env_bool("NOTIFY_NEAR_ZONE", False),
            "near_atr_threshold": float(os.getenv("NEAR_ATR_THRESHOLD", "0.8")),
            "max_alert_atr": float(os.getenv("MAX_ALERT_ATR", str(main.MAX_ALERT_ATR_DISTANCE))),
            "notify_activated": _env_bool("NOTIFY_ACTIVATED", True),
            "notify_invalidated": _env_bool("NOTIFY_INVALIDATED", True),
            "notify_expired": _env_bool("NOTIFY_EXPIRED", True),
            "discord_webhook": discord_webhook,
            "telegram_bot_token": tg_token,
            "telegram_chat_id": tg_chat_id,
        }
        cfg_path.write_text(json.dumps(cfg, ensure_ascii=False), encoding="utf-8")

        main.ALERTS_CONFIG_PATH = cfg_path
        main.ALERTS_STATE_PATH = state_path

        res = main.sync_limits_and_alerts(refresh=True, send_notifications=not dry_run)

        fetched_count = int(res.get("fetched_count", 0))
        expected_count = int(res.get("expected_count", 29))
        missing_feeds = res.get("missing_feeds", [])
        if missing_feeds:
            print(f"VAROVÁNÍ: Nepodařilo se stáhnout {len(missing_feeds)}/{expected_count} zdrojů: {', '.join(missing_feeds)}")
        if fetched_count == 0 or fetched_count < max(1, expected_count // 2):
            print(
                f"KRITICKÁ CHYBA: Načteno pouze {fetched_count}/{expected_count} datových zdrojů z Dukascopy! "
                "Běh končí s chybou (exit 1), aby výpadek dat nezůstal bez povšimnutí."
            )
            return 1

        limits = res.get("limits", [])
        active_trades = res.get("active_trades", [])
        sd_cnt, has_xau, has_btc = main._active_slot_counts(active_trades)
        xau_sfx = main._slot_suffix(has_xau, has_btc)
        c_4h = sum(1 for x in limits if x.get("timeframe") == "4H")
        c_1d = sum(1 for x in limits if x.get("timeframe") == "1D")
        print(
            f"Kontrola P4 ({main.STRATEGY_VERSION}) dokončena ({fetched_count}/{expected_count} zdrojů): "
            f"aktivní obchody {sd_cnt}/{main.MAX_CONCURRENT_POSITIONS}{xau_sfx} · "
            f"celkem {len(limits)} čekajících setupů ({c_4h}× 4H, {c_1d}× 1D)."
        )
        for tr in active_trades:
            print(
                f"  * ACTIVE {tr['key']:10s} [{tr.get('direction', ''):5s}] | "
                f"Entry {tr['entry']} | SL {tr['sl']} | TP {tr.get('tp', 'Trail')} | {tr.get('open_r', 0.0):+.2f}R"
            )
        for lim in limits[:8]:
            slbl = lim.get("strategy_label", lim.get("timeframe", ""))
            ap = " [A+]" if lim.get("a_plus") else ""
            dl = f"zbývá {lim['days_left']:.0f} d." if lim.get("days_left") is not None else "trailing"
            print(
                f"  - {lim['key']:10s} [{slbl:15s}] {lim['order_type']:16s}{ap} | "
                f"cena {lim['price']} -> Entry {lim['entry']} | vzdál. {lim['distance']} {lim['unit']} "
                f"({lim['distance_atr']}x ATR) | {dl}"
            )

        pin_dashboard = _env_bool("PIN_DASHBOARD", True)
        had_error = False

        # Při prvním spuštění nové strategie bez připnutého přehledu poslat krátké potvrzení
        if (not was_initialized) and (not pin_dashboard) and has_channel and (not dry_run):
            title = "Market Bot Online"
            plain = [f"Active: `{sd_cnt}/{main.MAX_CONCURRENT_POSITIONS}{xau_sfx}`", f"Pending: `{len(limits)}`"]
            tg_html = (
                f"<b>Market Bot Online</b>\n"
                f"Active: <code>{sd_cnt}/{main.MAX_CONCURRENT_POSITIONS}{xau_sfx}</code>\n"
                f"Pending: <code>{len(limits)}</code>"
            )
            init_res = main.dispatch_alert(cfg, "init", title, plain, tg_html, color=0x10B981)
            print("Úvodní potvrzení odesláno:", init_res.get("channels"), "Chyby:", init_res.get("errors"))
            if (not init_res.get("channels")) or init_res.get("errors"):
                had_error = True
        else:
            print(f"Odesláno upozornění v tomto běhu: {res.get('alerts_sent_now', 0)}")
            delivery_errors = res.get("delivery_errors") or []
            if delivery_errors:
                print("CHYBA DORUČENÍ:", " | ".join(delivery_errors))
                had_error = True

        # Vytvořit nebo tiše aktualizovat připnutý přehled (Telegram pin + edit / Discord PATCH)
        if pin_dashboard and has_channel and (not dry_run):
            pin_res = main.sync_pinned_dashboard(cfg, limits, active_trades=active_trades)
            print("Připnutý přehled (Pinned Dashboard):", pin_res.get("actions"), "Chyby:", pin_res.get("errors"))
            if (not pin_res.get("channels")) or pin_res.get("errors"):
                had_error = True

        # Pokud se nezměnil žádný stav zón/obchodů/alertů (jen 5m čas a plovoucí cena), nespamovat prázdný git commit
        if (not had_error) and orig_bytes is not None and orig_fp is not None and state_path.exists():
            try:
                after_raw = json.loads(state_path.read_text(encoding="utf-8"))
                if _meaningful_state_fingerprint(after_raw) == orig_fp:
                    state_path.write_bytes(orig_bytes)
            except Exception:
                pass

        if had_error:
            return 1

    return 0


if __name__ == "__main__":
    raise SystemExit(run_once())
