import argparse
import asyncio
import os
import subprocess

from local_ingest.vm_sync import run_vm_sync
from local_ingest.vision_runner import run_vision_sync, run_vision_backfill, run_vision_fill_gaps

from markets.futures.futuresDB import futures_DB
from markets.spot.spotDB import Spot_DB
from markets.options.optionsDB import Options_DB


def run_gaps_report(
    symbol: str = "BTC",
    exchange: str = "binance",
    markets: list[str] | None = None,
    table: str | None = None,
):
    os.environ["DATA_DIR"] = os.getenv("DATA_DIR", "data")
    os.environ["EXCHANGE"] = exchange.lower()
    symbol = symbol.upper().replace("USDT", "")

    if exchange == "deribit":
        selected = markets or ["options", "futures"]
    else:
        selected = markets or ["futures", "spot", "options"]

    for mkt in selected:
        if mkt == "futures":
            db = futures_DB(underlying=symbol)
        elif mkt == "spot":
            db = Spot_DB(symbol=symbol)
        elif mkt == "options":
            db = Options_DB(underlying=symbol)
        else:
            continue

        try:
            db.get_day_gaps_summary(table_name=table, up_to_yesterday=True, verbose=True)
        finally:
            db.close()


def main():
    parser = argparse.ArgumentParser(description="CLI Local de Crypto Miner")
    sub = parser.add_subparsers(dest="cmd", required=True)

    # 1. Pipeline VM -> Local DuckDB -> Cleanup
    p_sync = sub.add_parser("sync", help="Descarga de VMs, ingesta en DuckDB, verifica y borra")
    p_sync.add_argument("--vm", choices=["asia", "usa"], action="append", help="Filtrar VM(s)")
    p_sync.add_argument("--dry-run", action="store_true", help="Ingesta y verifica sin borrar archivos")

    # 2. Historicos diarios (Binance Vision o Deribit History REST)
    p_vis = sub.add_parser("vision", help="Descarga historicos diarios (Binance Vision / Deribit REST) a DuckDB")
    p_vis.add_argument("--exchange", choices=["binance", "deribit"], default="binance")
    p_vis.add_argument("--fill-gaps", action="store_true", help="Descarga unicamente los dias faltantes detectados en DuckDB")
    p_vis.add_argument("--table", default=None, help="Filtrar una tabla concreta al usar --fill-gaps")
    p_vis.add_argument("--symbol", default="BTC")
    p_vis.add_argument("--days", type=int, default=3)
    p_vis.add_argument("--market", choices=["futures", "spot", "options"], action="append")
    p_vis.add_argument("--uptodate", action="store_true", help="Rellena desde el ultimo dia en DB hasta ayer")
    p_vis.add_argument("--backfill", action="store_true", help="Descarga hacia atras indefinidamente desde el dia mas antiguo")
    p_vis.add_argument("--max-empty-days", type=int, default=7, help="Dias seguidos sin datos para detener el backfill")

    # 3. Poner todo al dia (VMs + Historicos)
    p_up = sub.add_parser("uptodate", help="Ejecuta sync de VMs y rellena dias faltantes historicos")
    p_up.add_argument("--exchange", choices=["binance", "deribit", "all"], default="all")
    p_up.add_argument("--symbol", default="BTC")
    p_up.add_argument("--days", type=int, default=7, help="Dias por defecto si la DB esta vacia")
    p_up.add_argument("--market", choices=["futures", "spot", "options"], action="append")
    p_up.add_argument("--dry-run", action="store_true", help="No borra archivos en VMs/local")

    # 4. Resumen de gaps en DuckDB
    p_gaps = sub.add_parser("gaps", help="Muestra el resumen de dias faltantes en las tablas reales de DuckDB")
    p_gaps.add_argument("--symbol", default="BTC")
    p_gaps.add_argument("--exchange", choices=["binance", "deribit"], default="binance")
    p_gaps.add_argument("--market", choices=["futures", "spot", "options"], action="append")
    p_gaps.add_argument("--table", default=None, help="Filtrar una tabla concreta (ej: trades)")

    # 5. Modo Live local (reutilizando Docker Compose)
    p_live = sub.add_parser("live", help="Levanta o para el collector en vivo en local via Docker")
    p_live.add_argument("--exchange", choices=["binance", "deribit"], required=True)
    p_live.add_argument("--stop", action="store_true", help="Detiene el contenedor limpiamente")

    args = parser.parse_args()

    if args.cmd == "sync":
        run_vm_sync(targets=args.vm, dry_run=args.dry_run)

    elif args.cmd == "vision":
        if args.fill_gaps:
            asyncio.run(
                run_vision_fill_gaps(
                    symbol=args.symbol,
                    markets=args.market,
                    table=args.table,
                    exchange=args.exchange,
                )
            )
        elif args.backfill:
            asyncio.run(
                run_vision_backfill(
                    symbol=args.symbol,
                    markets=args.market,
                    max_empty_days=args.max_empty_days,
                    exchange=args.exchange,
                )
            )
        else:
            asyncio.run(
                run_vision_sync(
                    symbol=args.symbol,
                    days=args.days,
                    markets=args.market,
                    uptodate=args.uptodate,
                    exchange=args.exchange,
                )
            )

    elif args.cmd == "uptodate":
        run_vm_sync(dry_run=args.dry_run)
        exchanges = ["binance", "deribit"] if args.exchange == "all" else [args.exchange]
        for ex in exchanges:
            asyncio.run(
                run_vision_sync(
                    symbol=args.symbol,
                    days=args.days,
                    markets=args.market,
                    uptodate=True,
                    exchange=ex,
                )
            )

    elif args.cmd == "gaps":
        run_gaps_report(
            symbol=args.symbol,
            exchange=args.exchange,
            markets=args.market,
            table=args.table,
        )

    elif args.cmd == "live":
        if args.stop:
            subprocess.run(
                ["docker", "compose", "--profile", args.exchange, "down", "--timeout", "20"],
                check=True,
            )
        else:
            subprocess.run(
                ["docker", "compose", "--profile", args.exchange, "up", "-d", "--build"],
                check=True,
            )


if __name__ == "__main__":
    main()