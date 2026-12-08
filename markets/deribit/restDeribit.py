import asyncio
from urllib.parse import urlencode

from core.restClient import RestClient


class RestDeribit(RestClient):
    BASE_URL = "https://www.deribit.com/api/v2/public"
    HISTORY_BASE_URL = "https://history.deribit.com/api/v2/public"

    @staticmethod
    def _opt_float(val) -> float | None:
        return float(val) if val is not None else None

    @classmethod
    async def fetch_contracts(cls, currency: str = "BTC") -> list[dict] | None:
        url = f"{cls.BASE_URL}/get_instruments?currency={currency}&kind=option&expired=false"
        data = await cls.get(url)
        return data.get("result") if data else None

    @classmethod
    async def fetch_book_summary(cls, currency: str = "BTC") -> list[dict] | None:
        url = f"{cls.BASE_URL}/get_book_summary_by_currency?currency={currency}&kind=option"
        data = await cls.get(url)
        return data.get("result") if data else None

    # =====================================================================
    #  HISTÓRICO REST (MODO VISION): TRADES Y LIQUIDACIONES
    # =====================================================================
    @classmethod
    async def fetch_trades_page(
        cls,
        start_ts: int,
        end_ts: int,
        currency: str = "BTC",
        kind: str = "future",
        instrument_name: str | None = None,
        count: int = 1000,
        sorting: str = "asc",
        use_history: bool = True,
        max_retries: int = 4,
    ) -> dict | None:
        """
        Descarga una página (máx. 1000 trades) en [start_ts, end_ts] (ms UTC).
        Si `instrument_name` se especifica, usa `by_instrument_and_time`.
        """
        base = cls.HISTORY_BASE_URL if use_history else cls.BASE_URL
        params: dict[str, str | int] = {
            "start_timestamp": int(start_ts),
            "end_timestamp": int(end_ts),
            "count": min(int(count), 1000),
            "sorting": sorting,
        }

        if instrument_name:
            endpoint = "get_last_trades_by_instrument_and_time"
            params["instrument_name"] = instrument_name
        else:
            endpoint = "get_last_trades_by_currency_and_time"
            params["currency"] = currency.upper()
            params["kind"] = kind

        url = f"{base}/{endpoint}?{urlencode(params)}"

        for attempt in range(max_retries):
            data = await cls.get(url)
            if isinstance(data, dict) and "result" in data:
                return data["result"]

            # Backoff progresivo ante rate limit (10028) o fallo temporal
            await asyncio.sleep(0.5 * (2 ** attempt))

        return None

    @classmethod
    async def fetch_historical_trades_raw(
        cls,
        start_ts: int,
        end_ts: int,
        currency: str = "BTC",
        kind: str = "future",
        instrument_name: str | None = None,
        use_history: bool = True,
        delay_s: float = 0.12,
    ) -> list[dict]:
        """
        Pagina de forma ascendente todo el rango [start_ts, end_ts] (ms UTC)
        y devuelve los trades crudos de Deribit deduplicados por `trade_id`.
        """
        all_trades: list[dict] = []
        seen_ids: set[str] = set()
        cursor = int(start_ts)
        end_ts = int(end_ts)

        while cursor <= end_ts:
            page = await cls.fetch_trades_page(
                start_ts=cursor,
                end_ts=end_ts,
                currency=currency,
                kind=kind,
                instrument_name=instrument_name,
                count=1000,
                sorting="asc",
                use_history=use_history,
            )
            if not page:
                break

            trades = page.get("trades") or []
            if not trades:
                break

            for t in trades:
                tid = t.get("trade_id")
                if tid is not None:
                    tid_str = str(tid)
                    if tid_str in seen_ids:
                        continue
                    seen_ids.add(tid_str)
                all_trades.append(t)

            if not page.get("has_more"):
                break

            last_ts = int(trades[-1]["timestamp"])
            # Mantiene `last_ts` para no perder trades en el borde del milisegundo;
            # si toda la página cayó en el mismo ms, fuerza avance +1ms.
            cursor = last_ts if last_ts > cursor else last_ts + 1

            if delay_s > 0:
                await asyncio.sleep(delay_s)

        return all_trades

    @classmethod
    async def fetch_historical_futures_trades_and_liquidations(
        cls,
        start_ts: int,
        end_ts: int,
        currency: str = "BTC",
        only_perpetual: bool = False,
        use_history: bool = True,
        delay_s: float = 0.12,
    ) -> dict[str, list[tuple]]:
        """
        Descarga trades y liquidaciones históricas de futuros en una sola pasada,
        normalizados al esquema de `futures_data.db`:
          - trades:       (price, qty, quoteQty, timestamp, taker)
          - liquidations: (side, order_type, price, average_price, qty, filled_qty, timestamp)
        """
        currency = currency.upper()
        instrument = f"{currency}-PERPETUAL" if only_perpetual else None

        raw_trades = await cls.fetch_historical_trades_raw(
            start_ts=start_ts,
            end_ts=end_ts,
            currency=currency,
            kind="future",
            instrument_name=instrument,
            use_history=use_history,
            delay_s=delay_s,
        )

        trades: list[tuple] = []
        liquidations: list[tuple] = []

        for t in raw_trades:
            symbol = t.get("instrument_name", "")
            price = float(t["price"])
            quote_qty = float(t["amount"])
            qty = quote_qty / price if price > 0 else 0.0
            ts = int(t["timestamp"])
            taker = 1 if t.get("direction") == "buy" else -1

            trades.append((symbol, price, qty, quote_qty, ts, taker))

            liq = t.get("liquidation")
            if liq:
                liq_side = -taker if liq == "M" else taker
                liquidations.append((symbol, liq_side, str(liq), price, qty, quote_qty, ts))
        return {
            "trades": trades,
            "liquidations": liquidations,
        }

    @classmethod
    async def fetch_historical_liquidations(
        cls,
        start_ts: int,
        end_ts: int,
        currency: str = "BTC",
        only_perpetual: bool = False,
        use_history: bool = True,
        delay_s: float = 0.12,
    ) -> list[tuple]:
        """Atajo que devuelve solo las liquidaciones históricas de futuros."""
        result = await cls.fetch_historical_futures_trades_and_liquidations(
            start_ts=start_ts,
            end_ts=end_ts,
            currency=currency,
            only_perpetual=only_perpetual,
            use_history=use_history,
            delay_s=delay_s,
        )
        return result["liquidations"]

    @classmethod
    async def fetch_historical_options_trades(
        cls,
        start_ts: int,
        end_ts: int,
        currency: str = "BTC",
        use_history: bool = True,
        delay_s: float = 0.12,
    ) -> list[tuple]:
        """
        Descarga trades históricos de opciones normalizados al esquema de `options_data.db`:
          (id, timestamp, symbol, price, qty, quoteQty, side, block)
        """
        raw_trades = await cls.fetch_historical_trades_raw(
            start_ts=start_ts,
            end_ts=end_ts,
            currency=currency.upper(),
            kind="option",
            use_history=use_history,
            delay_s=delay_s,
        )

        parsed: list[tuple] = []
        for t in raw_trades:
            raw_id = str(t.get("trade_id") or "").rsplit("-", 1)[-1]
            trade_id = int(raw_id) if raw_id.isdigit() else int(t.get("trade_seq") or 0)
            ts = int(t["timestamp"])
            symbol = t["instrument_name"]
            price = float(t["price"])
            qty = float(t["amount"])
            index_price = cls._opt_float(t.get("index_price"))
            quote_qty = price * qty * index_price if index_price is not None else None
            side = 1 if t.get("direction") == "buy" else -1
            block = str(t["block_trade_id"]) if t.get("block_trade_id") else None

            parsed.append((trade_id, ts, symbol, price, qty, quote_qty, side, block))

        return parsed