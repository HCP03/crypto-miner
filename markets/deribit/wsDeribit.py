import json


class WSDeribit:
    WS_URL = "wss://www.deribit.com/ws/api/v2"

    @staticmethod
    def _opt_float(val) -> float | None:
        return float(val) if val is not None else None

    @staticmethod
    def build_subscribe_msg(channels: list[str], req_id: int = 1) -> dict:
        return {
            "jsonrpc": "2.0",
            "id": req_id,
            "method": "public/subscribe",
            "params": {"channels": channels},
        }

    @classmethod
    def parse_trade(cls, message: dict) -> list[tuple] | None:
        if "params" not in message or "data" not in message["params"]:
            return None

        channel = message["params"].get("channel", "")
        if not channel.startswith("trades.option."):
            return None

        data_array = message["params"]["data"]
        parsed = []
        for t in data_array:
            raw_id = str(t.get("trade_id") or "").rsplit("-", 1)[-1]
            trade_id = int(raw_id) if raw_id.isdigit() else int(t.get("trade_seq") or 0)
            ts = int(t["timestamp"])
            symbol = t["instrument_name"]
            price = float(t["price"])
            qty = float(t["amount"])
            index_price = cls._opt_float(t.get("index_price"))
            # En opciones Deribit price viene en BTC/ETH; multiplicamos por index_price para quoteQty en USD
            quote_qty = price * qty * index_price if index_price is not None else None
            side = 1 if t.get("direction") == "buy" else -1
            block = str(t["block_trade_id"]) if t.get("block_trade_id") else None

            parsed.append((trade_id, ts, symbol, price, qty, quote_qty, side, block))

        return parsed or None

    @classmethod
    def parse_future_trade(
        cls, message: dict, only_perpetual: bool = False
    ) -> dict[str, list[tuple]] | None:
        """
        Parsea `trades.future.{currency}.100ms` y demultiplexa hacia las tablas
        `trades` y `liquidations` de `futures_data.db`.
        """
        if "params" not in message or "data" not in message["params"]:
            return None

        channel = message["params"].get("channel", "")
        if not channel.startswith("trades.future."):
            return None

        data_array = message["params"]["data"]
        trades: list[tuple] = []
        liquidations: list[tuple] = []

        for t in data_array:
            symbol = t.get("instrument_name", "")
            if only_perpetual and not symbol.endswith("-PERPETUAL"):
                continue

            price = float(t["price"])
            quote_qty = float(t["amount"])
            qty = quote_qty / price if price > 0 else 0.0
            ts = int(t["timestamp"])
            taker = 1 if t.get("direction") == "buy" else -1

            # Deribit futures.trades: (symbol, price, qty, quoteQty, timestamp, taker)
            trades.append((symbol, price, qty, quote_qty, ts, taker))

            liq = t.get("liquidation")
            if liq:
                liq_side = -taker if liq == "M" else taker
                # Deribit futures.liquidations: (symbol, side, liquidation_type, price, qty, quoteQty, timestamp)
                liquidations.append((symbol, liq_side, str(liq), price, qty, quote_qty, ts))

        if not trades and not liquidations:
            return None

        return {
            "trades": trades,
            "liquidations": liquidations,
        }

    @classmethod
    def parse_block_rfq_trade(cls, message: dict) -> list[tuple] | None:
        if "params" not in message or "data" not in message["params"]:
            return None

        channel = message["params"].get("channel", "")
        if not channel.startswith("block_rfq.trades."):
            return None

        raw_data = message["params"]["data"]
        items = raw_data if isinstance(raw_data, list) else [raw_data]

        parsed = []
        for t in items:
            if not isinstance(t, dict) or "timestamp" not in t:
                continue

            raw_id = t.get("id") if t.get("id") is not None else t.get("block_rfq_id")
            rfq_id = int(raw_id) if raw_id is not None else None
            ts = int(t["timestamp"])
            combo_id = str(t["combo_id"]) if t.get("combo_id") else None
            direction = str(t["direction"]) if t.get("direction") else None
            amount = cls._opt_float(t.get("amount"))
            price = cls._opt_float(t.get("price"))
            mark_price = cls._opt_float(t.get("mark_price"))

            legs = t.get("legs")
            hedge = t.get("hedge")
            index_prices = t.get("index_prices")

            legs_json = json.dumps(legs, separators=(",", ":")) if legs is not None else None
            hedge_json = json.dumps(hedge, separators=(",", ":")) if hedge is not None else None
            index_prices_json = (
                json.dumps(index_prices, separators=(",", ":"))
                if index_prices is not None
                else None
            )

            parsed.append((
                rfq_id,
                ts,
                combo_id,
                direction,
                amount,
                price,
                mark_price,
                legs_json,
                hedge_json,
                index_prices_json,
            ))

        return parsed or None

    @classmethod
    def build_ticker_payload(cls, d: dict) -> dict | None:
        symbol = d.get("instrument_name")
        raw_ts = d.get("timestamp")
        if not symbol or raw_ts is None:
            return None

        ts = int(raw_ts)
        greeks = d.get("greeks") or {}
        stats = d.get("stats") or {}

        mark_price = cls._opt_float(d.get("mark_price"))
        bid_iv = cls._opt_float(d.get("bid_iv"))
        ask_iv = cls._opt_float(d.get("ask_iv"))
        mark_iv = cls._opt_float(d.get("mark_iv"))
        under_price = cls._opt_float(d.get("underlying_price"))

        delta = cls._opt_float(greeks.get("delta"))
        theta = cls._opt_float(greeks.get("theta"))
        gamma = cls._opt_float(greeks.get("gamma"))
        vega = cls._opt_float(greeks.get("vega"))

        oi = cls._opt_float(d.get("open_interest"))
        oi_usd = oi * under_price if (oi is not None and under_price is not None) else None
        vol_24h = cls._opt_float(stats.get("volume_usd"))

        griegas_tuple = (
            symbol,
            mark_price,
            bid_iv,
            ask_iv,
            mark_iv,
            delta,
            theta,
            gamma,
            vega,
            ts,
        )

        oi_tuple = (symbol, ts, oi, oi_usd)

        best_bid_px = cls._opt_float(d.get("best_bid_price"))
        best_bid_qty = cls._opt_float(d.get("best_bid_amount"))
        best_ask_px = cls._opt_float(d.get("best_ask_price"))
        best_ask_qty = cls._opt_float(d.get("best_ask_amount"))

        bids = (
            [[best_bid_px, best_bid_qty]]
            if best_bid_px is not None and best_bid_px > 0 and best_bid_qty is not None
            else []
        )
        asks = (
            [[best_ask_px, best_ask_qty]]
            if best_ask_px is not None and best_ask_px > 0 and best_ask_qty is not None
            else []
        )

        ob_tuple = (
            symbol,
            ts,
            ts,
            bids,
            asks,
            bid_iv,
            ask_iv,
            mark_iv,
            mark_price,
            under_price,
            delta,
            gamma,
            vega,
            theta,
            oi,
            vol_24h,
        )

        return {
            "griegas": griegas_tuple,
            "oi": oi_tuple,
            "top_orderbook": ob_tuple,
        }

    @classmethod
    def parse_ticker_to_binance_schema(cls, message: dict) -> dict | None:
        if "params" not in message or "data" not in message["params"]:
            return None

        channel = message["params"].get("channel", "")
        if not channel.startswith("ticker."):
            return None

        return cls.build_ticker_payload(message["params"]["data"])


class DeribitTickerParser:
    """
    Parser con estado en memoria para combinar canales completos (`ticker.*.100ms`)
    con canales incrementales (`incremental_ticker.*`) sin perder campos no modificados.
    """

    def __init__(self):
        self._state: dict[str, dict] = {}

    def parse(self, message: dict) -> dict | None:
        if "params" not in message or "data" not in message["params"]:
            return None

        channel = message["params"].get("channel", "")
        d = message["params"]["data"]
        if not isinstance(d, dict):
            return None

        if channel.startswith("ticker."):
            return WSDeribit.build_ticker_payload(d)

        if channel.startswith("incremental_ticker."):
            symbol = d.get("instrument_name")
            if not symbol:
                return None

            if d.get("type") == "snapshot":
                snapshot = dict(d)
                if isinstance(d.get("greeks"), dict):
                    snapshot["greeks"] = dict(d["greeks"])
                if isinstance(d.get("stats"), dict):
                    snapshot["stats"] = dict(d["stats"])
                self._state[symbol] = snapshot
                return WSDeribit.build_ticker_payload(snapshot)

            state = self._state.get(symbol)
            if state is None:
                return None

            for k, v in d.items():
                if k in ("greeks", "stats") and isinstance(v, dict):
                    nested = state.get(k)
                    if isinstance(nested, dict):
                        nested.update(v)
                    else:
                        state[k] = dict(v)
                else:
                    state[k] = v

            return WSDeribit.build_ticker_payload(state)

        return None