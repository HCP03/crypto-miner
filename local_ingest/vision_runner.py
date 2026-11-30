import asyncio
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

from markets.futures.futuresDB import futures_DB
from markets.futures.restFutures import RestFutures
from markets.spot.spotDB import Spot_DB
from markets.spot.restSpot import RestSpot


async def run_vision_sync(
    symbol: str = "BTC",
    days: int = 3,
    markets: list[str] | None = None,
    uptodate: bool = False,
):
    os.environ["DATA_DIR"] = os.getenv("DATA_DIR", "data")
    os.environ["EXCHANGE"] = "binance"

    symbol = symbol.upper().replace("USDT", "")
    markets = markets or ["futures", "spot"]
    today = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
    default_dates = [today - timedelta(days=i) for i in range(days, 0, -1)]
    tmp_root = Path(os.environ["DATA_DIR"]) / "tmp_vision"

    if "futures" in markets:
        db = futures_DB(underlying=symbol)
        try:
            target_dates = db.get_missing_days(default_days=days) if uptodate else default_dates
            if not target_dates:
                print(f"[VISION FUTURES] {symbol} ya esta al dia.")
            for d in target_dates:
                ok = await RestFutures.sync_day_vision(symbol, d, db, tmp_root / "futures" / symbol)
                print(f"[VISION FUTURES] {symbol} {d.strftime('%Y-%m-%d')} -> {'OK' if ok else 'SIN DATOS'}")
        finally:
            db.close()
            await RestFutures.close_session()

    if "spot" in markets:
        db = Spot_DB(symbol=symbol)
        try:
            target_dates = db.get_missing_days(default_days=days) if uptodate else default_dates
            if not target_dates:
                print(f"[VISION SPOT] {symbol} ya esta al dia.")
            for d in target_dates:
                ok = await RestSpot.sync_day_vision(symbol, d, db, tmp_root / "spot" / symbol)
                print(f"[VISION SPOT] {symbol} {d.strftime('%Y-%m-%d')} -> {'OK' if ok else 'SIN DATOS'}")
        finally:
            db.close()
            await RestSpot.close_session()

async def _backfill_market(
    market_name: str,
    symbol: str,
    db,
    rest_cls,
    tmp_dir: Path,
    max_empty_days: int = 7,
):
    today = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
    oldest = db.get_oldest_ingested_day()
    cur = (oldest - timedelta(days=1)) if oldest else (today - timedelta(days=1))

    empty_streak = 0
    print(f"[BACKFILL {market_name.upper()}] {symbol} iniciando hacia atras desde {cur.strftime('%Y-%m-%d')} (Ctrl+C para parar)")

    try:
        while empty_streak < max_empty_days:
            ok = await rest_cls.sync_day_vision(symbol, cur, db, tmp_dir)
            date_str = cur.strftime("%Y-%m-%d")

            if ok:
                empty_streak = 0
                print(f"[BACKFILL {market_name.upper()}] {symbol} {date_str} -> OK")
            else:
                empty_streak += 1
                print(
                    f"[BACKFILL {market_name.upper()}] {symbol} {date_str} -> SIN DATOS "
                    f"({empty_streak}/{max_empty_days})"
                )

            cur -= timedelta(days=1)

        print(f"[BACKFILL {market_name.upper()}] {symbol} fin de historico alcanzado.")
    except (KeyboardInterrupt, asyncio.CancelledError):
        print(f"\n[BACKFILL {market_name.upper()}] Detenido por el usuario en {cur.strftime('%Y-%m-%d')}. Guardando DB...")
    finally:
        db.close()
        await rest_cls.close_session()


async def run_vision_backfill(
    symbol: str = "BTC",
    markets: list[str] | None = None,
    max_empty_days: int = 7,
):
    os.environ["DATA_DIR"] = os.getenv("DATA_DIR", "data")
    os.environ["EXCHANGE"] = "binance"

    symbol = symbol.upper().replace("USDT", "")
    markets = markets or ["futures", "spot"]
    tmp_root = Path(os.environ["DATA_DIR"]) / "tmp_vision"

    if "futures" in markets:
        db = futures_DB(underlying=symbol)
        await _backfill_market("futures", symbol, db, RestFutures, tmp_root / "futures" / symbol, max_empty_days)

    if "spot" in markets:
        db = Spot_DB(symbol=symbol)
        await _backfill_market("spot", symbol, db, RestSpot, tmp_root / "spot" / symbol, max_empty_days)