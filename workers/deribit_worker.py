import asyncio
import calendar
import os
from datetime import datetime, timezone, date
from functools import partial

from core.writer import StreamWriter
from core.lifecycle import WorkerLifecycle
from core.logger import get_logger
from core.restClient import RestClient
from core.routines import RoutineManager
from core.wsClient import WSClient

from markets.deribit.restDeribit import RestDeribit
from markets.deribit.wsDeribit import WSDeribit, DeribitTickerParser


def _env_flag(name: str, default: bool = True) -> bool:
    return os.getenv(name, str(default)).strip().lower() in ("1", "true", "yes", "on")


class _CompositeWriter:
    """Agrupa varios StreamWriter para gestionarlos juntos en WorkerLifecycle."""
    def __init__(self, writers: list[StreamWriter], underlying: str):
        self.writers = writers
        self.log = get_logger(f"DERIBIT-{underlying}")

    def close(self):
        for w in self.writers:
            w.close()


# =====================================================================
#  OPTIONS: ENRUTADOR Y THROTTLING DE SUPERFICIE EN MEMORIA (SIN DUCKDB)
# =====================================================================
class DeribitSurfaceRouter:
    def __init__(self, griegas_handler, oi_handler, ob_handler):
        self.griegas_handler = griegas_handler
        self.oi_handler = oi_handler
        self.ob_handler = ob_handler

        self.fast_symbols: set[str] = set()
        self.last_saved_ts: dict[str, int] = {}
        self.last_tob: dict[str, tuple] = {}
        self.last_oi: dict[str, float | None] = {}
        self.last_griegas: dict[str, tuple] = {}

    def route(self, parsed_dict: dict | None):
        if not parsed_dict:
            return

        # 1. top_orderbook con throttling (mismo criterio que Binance SurfaceStateCache)
        ob_row = parsed_dict.get("top_orderbook")
        if ob_row:
            symbol, ts_ms, _, bids, asks = ob_row[:5]
            if bids or asks:
                last_ts = self.last_saved_ts.get(symbol, 0)
                elapsed_ms = ts_ms - last_ts

                current_tob = (
                    bids[0][0] if bids else None,
                    bids[0][1] if bids else None,
                    asks[0][0] if asks else None,
                    asks[0][1] if asks else None,
                )
                tob_changed = self.last_tob.get(symbol) != current_tob

                should_save = False
                if symbol in self.fast_symbols:
                    if elapsed_ms >= 1000 or (tob_changed and elapsed_ms >= 250):
                        should_save = True
                elif elapsed_ms >= 5000:
                    should_save = True

                if should_save:
                    self.last_saved_ts[symbol] = ts_ms
                    self.last_tob[symbol] = current_tob
                    self.ob_handler(ob_row)

        # 2. oi (solo si cambia el valor de OI)
        oi_row = parsed_dict.get("oi")
        if oi_row:
            sym, oi_val = oi_row[0], oi_row[2]
            if sym not in self.last_oi or self.last_oi[sym] != oi_val:
                self.last_oi[sym] = oi_val
                self.oi_handler(oi_row)

        # 3. griegas (solo si cambia markPrice, IVs o griegas)
        g_row = parsed_dict.get("griegas")
        if g_row:
            g_sym = g_row[0]
            g_sig = g_row[1:9]
            if self.last_griegas.get(g_sym) != g_sig:
                self.last_griegas[g_sym] = g_sig
                self.griegas_handler(g_row)


def _is_last_friday_of_month(d: date) -> bool:
    if d.weekday() != 4:
        return False
    _, last_day = calendar.monthrange(d.year, d.month)
    return (last_day - d.day) < 7


async def select_active_liquidity_surface(underlying: str) -> tuple[list[str], set[str]]:
    summary = await RestDeribit.fetch_book_summary(currency=underlying)
    if not summary:
        return [], set()

    today = datetime.now(timezone.utc).date()
    parsed_exps: dict[str, date] = {}

    for item in summary:
        inst = item["instrument_name"]
        try:
            exp_str = inst.split("-")[1]
            if exp_str not in parsed_exps:
                d = datetime.strptime(exp_str, "%d%b%y").date()
                if d >= today:
                    parsed_exps[exp_str] = d
        except Exception:
            continue

    sorted_dates = sorted(parsed_exps.items(), key=lambda x: x[1])
    if not sorted_dates:
        return [], set()

    short_dte_exps = {s for s, d in sorted_dates[:2] if (d - today).days <= 2}
    if not short_dte_exps:
        short_dte_exps = {sorted_dates[0][0]}

    fridays = [s for s, d in sorted_dates if d.weekday() == 4]
    weeklies = set(fridays[:2])

    monthlies = [s for s, d in sorted_dates if _is_last_friday_of_month(d)]
    front_month = set(monthlies[:1])

    quarterlies = [
        s for s, d in sorted_dates
        if _is_last_friday_of_month(d) and d.month in (3, 6, 9, 12)
    ]
    two_quarterlies = set(quarterlies[:2])

    structural_exps = front_month | two_quarterlies
    target_exps = short_dte_exps | weeklies | structural_exps

    selected_symbols: list[str] = []
    fast_symbols: set[str] = set()

    for item in summary:
        parts = item["instrument_name"].split("-")
        if len(parts) < 4:
            continue

        exp_str = parts[1]
        if exp_str not in target_exps:
            continue

        strike = float(parts[2])
        opt_type = parts[3]
        under_price = item.get("underlying_price") or item.get("estimated_delivery_price")

        if not under_price or under_price <= 0:
            continue

        moneyness = strike / under_price
        sym = item["instrument_name"]

        if 0.75 <= moneyness <= 1.25:
            selected_symbols.append(sym)
            if 0.88 <= moneyness <= 1.12 or exp_str in short_dte_exps:
                fast_symbols.add(sym)
        elif 0.50 <= moneyness < 0.75 and opt_type == "P" and exp_str in structural_exps:
            selected_symbols.append(sym)
        elif 1.25 < moneyness <= 1.50 and opt_type == "C" and exp_str in structural_exps:
            selected_symbols.append(sym)

    inc_count = len(selected_symbols) - len(fast_symbols)
    print(
        f"[Deribit {underlying}] {len(target_exps)} vencimientos | "
        f"{len(selected_symbols)} contratos (ticker.100ms: {len(fast_symbols)} | incremental_ticker: {inc_count})",
        flush=True,
    )
    return selected_symbols, fast_symbols


async def execute_options_contracts_snapshot(writer: StreamWriter, underlying: str):
    contracts = await RestDeribit.fetch_contracts(currency=underlying)
    if not contracts:
        return

    tuples = []
    for c in contracts:
        exp_ts = int(c["expiration_timestamp"])
        exp_date = datetime.fromtimestamp(exp_ts / 1000, tz=timezone.utc).strftime("%Y-%m-%d")
        tuples.append((c["instrument_name"], exp_ts, exp_date, float(c["strike"]), c["option_type"]))

    writer.insert_many("options", tuples)


async def manage_deribit_tickers_ws(
    underlying: str,
    router: DeribitSurfaceRouter,
    rebalance_minutes: int = 30,
):
    current_config: tuple[frozenset[str], frozenset[str]] | None = None
    ws_task: asyncio.Task | None = None

    try:
        while True:
            symbols, fast_syms = await select_active_liquidity_surface(underlying)
            router.fast_symbols = fast_syms

            if not symbols:
                print(
                    f"[Deribit Surface {underlying}] Superficie vacia. Reintentando en 15s...",
                    flush=True,
                )
                await asyncio.sleep(15)
                continue

            new_config = (frozenset(symbols), frozenset(fast_syms))
            if new_config != current_config or ws_task is None or ws_task.done():
                if ws_task is not None and not ws_task.done():
                    ws_task.cancel()
                    await asyncio.gather(ws_task, return_exceptions=True)

                channels = [
                    f"ticker.{sym}.100ms" if sym in fast_syms else f"incremental_ticker.{sym}"
                    for sym in symbols
                ]
                ticker_parser = DeribitTickerParser()

                ws_task = asyncio.create_task(
                    WSClient.fetch(
                        url=WSDeribit.WS_URL,
                        parser_callback=ticker_parser.parse,
                        handler_callback=router.route,
                        subscribe_msg=WSDeribit.build_subscribe_msg(channels, req_id=2),
                    )
                )
                current_config = new_config

            await asyncio.sleep(rebalance_minutes * 60)
    except asyncio.CancelledError:
        if ws_task is not None and not ws_task.done():
            ws_task.cancel()
            await asyncio.gather(ws_task, return_exceptions=True)
        raise


# =====================================================================
#  WORKER UNIFICADO DERIBIT (LIVE ONLY)
# =====================================================================
async def run_deribit_worker(
    underlying: str = "BTC",
    enable_futures: bool = True,
    enable_options: bool = True,
    enable_block_rfq: bool = True,
    futures_only_perpetual: bool = False,
    options_snapshot_min: int = 60,
    export_dir: str = "exports",
):
    os.environ["EXCHANGE"] = "deribit"
    underlying = underlying.upper().replace("USDT", "")
    print(f"Iniciando Deribit Live Worker para {underlying}...", flush=True)

    writers: list[StreamWriter] = []
    tasks: list[asyncio.Task] = []

    # 1. FUTURES (Trades + Liquidaciones embebidas -> futures_data.db)
    if enable_futures:
        fut_writer = StreamWriter(underlying=underlying, db_type="futures", export_dir=export_dir)
        writers.append(fut_writer)

        fut_trades_handler = fut_writer.make_ws_handler("trades")
        fut_liq_handler = fut_writer.make_ws_handler("liquidations")

        def futures_trade_router(parsed_dict: dict | None):
            if not parsed_dict:
                return
            if parsed_dict.get("trades"):
                fut_trades_handler(parsed_dict["trades"])
            if parsed_dict.get("liquidations"):
                fut_liq_handler(parsed_dict["liquidations"])

        fut_parser = partial(
            WSDeribit.parse_future_trade,
            only_perpetual=futures_only_perpetual,
        )

        tasks.extend([
            asyncio.create_task(
                WSClient.fetch(
                    url=WSDeribit.WS_URL,
                    parser_callback=fut_parser,
                    handler_callback=futures_trade_router,
                    subscribe_msg=WSDeribit.build_subscribe_msg(
                        [f"trades.future.{underlying}.100ms"], req_id=4
                    ),
                ),
                name="deribit_ws_fut_trades_liq",
            ),
            asyncio.create_task(fut_writer.auto_flush_loop(interval=5), name="flush_futures"),
        ])

    # 2. OPTIONS (Contratos REST + Trades WS + Surface Tickers WS + Block RFQ WS)
    if enable_options:
        opt_writer = StreamWriter(underlying=underlying, db_type="options", export_dir=export_dir)
        writers.append(opt_writer)

        trades_handler = opt_writer.make_ws_handler("trades")
        griegas_handler = opt_writer.make_ws_handler("griegas")
        oi_handler = opt_writer.make_ws_handler("oi")
        ob_handler = opt_writer.make_ws_handler("top_orderbook")

        router = DeribitSurfaceRouter(
            griegas_handler=griegas_handler,
            oi_handler=oi_handler,
            ob_handler=ob_handler,
        )

        async def _options_snapshot():
            await execute_options_contracts_snapshot(opt_writer, underlying)

        tasks.extend([
            asyncio.create_task(
                RoutineManager.periodic_snapshot_loop(opt_writer, _options_snapshot, options_snapshot_min),
                name="deribit_rest_opt_contracts",
            ),
            asyncio.create_task(
                WSClient.fetch(
                    url=WSDeribit.WS_URL,
                    parser_callback=WSDeribit.parse_trade,
                    handler_callback=trades_handler,
                    subscribe_msg=WSDeribit.build_subscribe_msg(
                        [f"trades.option.{underlying}.100ms"], req_id=1
                    ),
                ),
                name="deribit_ws_opt_trades",
            ),
            asyncio.create_task(
                manage_deribit_tickers_ws(underlying, router, rebalance_minutes=30),
                name="deribit_ws_opt_surface",
            ),
            asyncio.create_task(opt_writer.auto_flush_loop(interval=5), name="flush_options"),
        ])

        if enable_block_rfq:
            block_rfq_handler = opt_writer.make_ws_handler("block_rfq_trades")
            tasks.append(
                asyncio.create_task(
                    WSClient.fetch(
                        url=WSDeribit.WS_URL,
                        parser_callback=WSDeribit.parse_block_rfq_trade,
                        handler_callback=block_rfq_handler,
                        subscribe_msg=WSDeribit.build_subscribe_msg(
                            [f"block_rfq.trades.{underlying}"], req_id=3
                        ),
                    ),
                    name="deribit_ws_block_rfq",
                )
            )

    if not tasks:
        print("[Deribit Worker] No hay ningun mercado habilitado. Saliendo.", flush=True)
        return

    composite = _CompositeWriter(writers, underlying)
    lifecycle = WorkerLifecycle(composite, RestClient, "Deribit Live Worker", underlying)
    await lifecycle.run(tasks)


if __name__ == "__main__":
    SYMBOL = os.getenv("UNDERLYING", "BTC")
    asyncio.run(
        run_deribit_worker(
            underlying=SYMBOL,
            enable_futures=_env_flag("ENABLE_FUTURES", True),
            enable_options=_env_flag("ENABLE_OPTIONS", True),
            enable_block_rfq=_env_flag("ENABLE_BLOCK_RFQ", True),
            futures_only_perpetual=_env_flag("DERIBIT_FUTURES_ONLY_PERP", False),
        )
    )