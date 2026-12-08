import asyncio
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

from markets.futures.futuresDB import futures_DB
from markets.futures.restFutures import RestFutures
from markets.spot.spotDB import Spot_DB
from markets.spot.restSpot import RestSpot
from markets.options.optionsDB import Options_DB
from markets.deribit.restDeribit import RestDeribit


def _resolve_markets(exchange: str, markets: list[str] | None) -> list[str]:
    if exchange == "deribit":
        valid = {"futures", "options"}
        default = ["futures", "options"]
    else:
        valid = {"futures", "spot"}
        default = ["futures", "spot"]

    if not markets:
        return default
    return [m for m in markets if m in valid]


def _open_market_pair(exchange: str, market_name: str, symbol: str, tmp_root: Path):
    if exchange == "deribit":
        if market_name == "futures":
            return futures_DB(underlying=symbol), RestDeribit, tmp_root / "deribit" / "futures" / symbol
        if market_name == "options":
            return Options_DB(underlying=symbol), RestDeribit, tmp_root / "deribit" / "options" / symbol
        return None, None, None

    if market_name == "futures":
        return futures_DB(underlying=symbol), RestFutures, tmp_root / "futures" / symbol
    if market_name == "spot":
        return Spot_DB(symbol=symbol), RestSpot, tmp_root / "spot" / symbol
    return None, None, None


async def run_vision_sync(
    symbol: str = "BTC",
    days: int = 3,
    markets: list[str] | None = None,
    uptodate: bool = False,
    exchange: str = "binance",
):
    exchange = exchange.lower()
    os.environ["DATA_DIR"] = os.getenv("DATA_DIR", "data")
    os.environ["EXCHANGE"] = exchange

    symbol = symbol.upper().replace("USDT", "")
    selected_markets = _resolve_markets(exchange, markets)
    today = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
    default_dates = [today - timedelta(days=i) for i in range(days, 0, -1)]
    tmp_root = Path(os.environ["DATA_DIR"]) / "tmp_vision"
    tag = exchange.upper()

    for mkt_name in selected_markets:
        db, rest_cls, tmp_dir = _open_market_pair(exchange, mkt_name, symbol, tmp_root)
        if db is None:
            continue

        try:
            if uptodate:
                if exchange == "deribit" and mkt_name == "options":
                    target_dates = db.get_missing_days(table_name="trades", default_days=days)
                else:
                    target_dates = db.get_missing_days(default_days=days)
            else:
                target_dates = default_dates

            if not target_dates:
                print(f"[VISION {tag} {mkt_name.upper()}] {symbol} ya esta al dia.")
            for d in target_dates:
                ok = await rest_cls.sync_day_vision(symbol, d, db, tmp_dir)
                print(f"[VISION {tag} {mkt_name.upper()}] {symbol} {d.strftime('%Y-%m-%d')} -> {'OK' if ok else 'SIN DATOS'}")
        finally:
            db.close()
            await rest_cls.close_session()


async def _backfill_market(
    exchange: str,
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
    tag = f"{exchange.upper()} {market_name.upper()}"
    print(f"[BACKFILL {tag}] {symbol} iniciando hacia atras desde {cur.strftime('%Y-%m-%d')} (Ctrl+C para parar)")

    try:
        while empty_streak < max_empty_days:
            ok = await rest_cls.sync_day_vision(symbol, cur, db, tmp_dir)
            date_str = cur.strftime("%Y-%m-%d")

            if ok:
                empty_streak = 0
                print(f"[BACKFILL {tag}] {symbol} {date_str} -> OK")
            else:
                empty_streak += 1
                print(f"[BACKFILL {tag}] {symbol} {date_str} -> SIN DATOS ({empty_streak}/{max_empty_days})")

            cur -= timedelta(days=1)

        print(f"[BACKFILL {tag}] {symbol} fin de historico alcanzado.")
    except (KeyboardInterrupt, asyncio.CancelledError):
        print(f"\n[BACKFILL {tag}] Detenido por el usuario en {cur.strftime('%Y-%m-%d')}. Guardando DB...")
    finally:
        db.close()
        await rest_cls.close_session()


async def run_vision_backfill(
    symbol: str = "BTC",
    markets: list[str] | None = None,
    max_empty_days: int = 7,
    exchange: str = "binance",
):
    exchange = exchange.lower()
    os.environ["DATA_DIR"] = os.getenv("DATA_DIR", "data")
    os.environ["EXCHANGE"] = exchange

    symbol = symbol.upper().replace("USDT", "")
    selected_markets = _resolve_markets(exchange, markets)
    tmp_root = Path(os.environ["DATA_DIR"]) / "tmp_vision"

    for mkt_name in selected_markets:
        db, rest_cls, tmp_dir = _open_market_pair(exchange, mkt_name, symbol, tmp_root)
        if db is None:
            continue
        await _backfill_market(exchange, mkt_name, symbol, db, rest_cls, tmp_dir, max_empty_days)


async def run_vision_fill_gaps(
    symbol: str = "BTC",
    markets: list[str] | None = None,
    table: str | None = None,
    exchange: str = "binance",
):
    exchange = exchange.lower()
    os.environ["DATA_DIR"] = os.getenv("DATA_DIR", "data")
    os.environ["EXCHANGE"] = exchange

    symbol = symbol.upper().replace("USDT", "")
    selected_markets = _resolve_markets(exchange, markets)
    tmp_root = Path(os.environ["DATA_DIR"]) / "tmp_vision"
    tag = exchange.upper()

    for mkt_name in selected_markets:
        db, rest_cls, tmp_dir = _open_market_pair(exchange, mkt_name, symbol, tmp_root)
        if db is None:
            continue

        try:
            print(f"[FILL-GAPS {tag} {mkt_name.upper()}] Escaneando gaps de {symbol}...", flush=True)
            target_table = table or ("trades" if exchange == "deribit" and mkt_name == "options" else None)
            gap_dates = db.get_missing_days(table_name=target_table, include_gaps=True)
            if not gap_dates:
                print(f"[FILL-GAPS {tag} {mkt_name.upper()}] {symbol} sin gaps pendientes.")
                continue

            print(f"[FILL-GAPS {tag} {mkt_name.upper()}] {symbol} intentando descargar {len(gap_dates)} dia(s) faltantes...")
            for d in gap_dates:
                ok = await rest_cls.sync_day_vision(symbol, d, db, tmp_dir)
                print(f"[FILL-GAPS {tag} {mkt_name.upper()}] {symbol} {d.strftime('%Y-%m-%d')} -> {'OK' if ok else 'SIN DATOS'}")
        except (KeyboardInterrupt, asyncio.CancelledError):
            print(f"\n[FILL-GAPS {tag} {mkt_name.upper()}] Detenido, guardando DB...")
            break
        finally:
            db.close()
            await rest_cls.close_session()