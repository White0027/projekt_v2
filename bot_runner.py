"""
Standalone 24/7 spouštěč alertů pro GitHub Actions (Discord / Telegram).
Používá úplně stejnou strategii P4 Hybrid (expirace 50 d. pro 4H / 180 d. pro 1D) jako main.py,
ale tajné klíče čte bezpečně z proměnných prostředí (GitHub Secrets)
a svůj stav ukládá odděleně do bot_state.json.
"""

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
    if state_path.exists():
        try:
            st_raw = json.loads(state_path.read_text(encoding="utf-8"))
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
        c_4h = sum(1 for x in limits if x.get("timeframe") == "4H")
        c_1d = sum(1 for x in limits if x.get("timeframe") == "1D")
        print(
            f"Kontrola P4 ({main.STRATEGY_VERSION}) dokončena ({fetched_count}/{expected_count} zdrojů): "
            f"celkem {len(limits)} aktivních setupů ({c_4h}× 4H, {c_1d}× 1D)."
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
            plain = [f"Tracking `{len(limits)}` active setups."]
            tg_html = f"<b>Market Bot Online</b>\nTracking <code>{len(limits)}</code> active setups."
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
            pin_res = main.sync_pinned_dashboard(cfg, limits)
            print("Připnutý přehled (Pinned Dashboard):", pin_res.get("actions"), "Chyby:", pin_res.get("errors"))
            if (not pin_res.get("channels")) or pin_res.get("errors"):
                had_error = True

        if had_error:
            return 1

    return 0


if __name__ == "__main__":
    raise SystemExit(run_once())
