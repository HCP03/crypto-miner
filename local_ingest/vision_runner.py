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
    if oldest:
        db.reset_vision_day(oldest)
        cur = oldest
    else:
        cur = today - timedelta(days=1)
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

async def run_vision_fill_gaps(
    symbol: str = "BTC",
    markets: list[str] | None = None,
    table: str | None = None,
):
    os.environ["DATA_DIR"] = os.getenv("DATA_DIR", "data")
    os.environ["EXCHANGE"] = "binance"

    symbol = symbol.upper().replace("USDT", "")
    markets = markets or ["futures", "spot"]
    tmp_root = Path(os.environ["DATA_DIR"]) / "tmp_vision"

    market_configs = []
    if "futures" in markets:
        market_configs.append(("futures", futures_DB(underlying=symbol), RestFutures, tmp_root / "futures" / symbol))
    if "spot" in markets:
        market_configs.append(("spot", Spot_DB(symbol=symbol), RestSpot, tmp_root / "spot" / symbol))

    for mkt_name in markets:
        if mkt_name == "futures":
            db, rest_cls, tmp_dir = futures_DB(underlying=symbol), RestFutures, tmp_root / "futures" / symbol
        elif mkt_name == "spot":
            db, rest_cls, tmp_dir = Spot_DB(symbol=symbol), RestSpot, tmp_root / "spot" / symbol
        else:
            continue

        try:
            print(f"[FILL-GAPS {mkt_name.upper()}] Escaneando gaps de {symbol}...", flush=True)
            gap_dates = db.get_missing_days(table_name=table, include_gaps=True)
            if not gap_dates:
                print(f"[FILL-GAPS {mkt_name.upper()}] {symbol} sin gaps pendientes.")
                continue

            print(f"[FILL-GAPS {mkt_name.upper()}] {symbol} intentando descargar {len(gap_dates)} dia(s) faltantes...")
            for d in gap_dates:
                ok = await rest_cls.sync_day_vision(symbol, d, db, tmp_dir)
                print(f"[FILL-GAPS {mkt_name.upper()}] {symbol} {d.strftime('%Y-%m-%d')} -> {'OK' if ok else 'SIN DATOS'}")
        except (KeyboardInterrupt, asyncio.CancelledError):
            print(f"\n[FILL-GAPS {mkt_name.upper()}] Detenido, guardando DB...")
            break
        finally:
            db.close()
            await rest_cls.close_session()