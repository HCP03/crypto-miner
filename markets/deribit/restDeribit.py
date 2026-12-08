from core.restClient import RestClient
from datetime import datetime, timezone

class RestDeribit(RestClient):
    BASE_URL = "https://www.deribit.com/api/v2/public"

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

    @staticmethod
    def _ensure_vision_log(con):
        con.execute("""
            CREATE TABLE IF NOT EXISTS vision_sync_log (
                table_name VARCHAR,
                date_str VARCHAR,
                synced_at BIGINT
            );
        """)

    @staticmethod
    def _is_vision_synced(con, table_name: str, date_str: str) -> bool:
        row = con.execute(
            "SELECT 1 FROM vision_sync_log WHERE table_name = ? AND date_str = ? LIMIT 1;",
            [table_name, date_str],
        ).fetchone()
        return row is not None

    @staticmethod
    def _mark_vision_synced(con, table_name: str, date_str: str):
        now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
        con.execute(
            "DELETE FROM vision_sync_log WHERE table_name = ? AND date_str = ?;",
            [table_name, date_str],
        )
        con.execute(
            "INSERT INTO vision_sync_log (table_name, date_str, synced_at) VALUES (?, ?, ?);",
            [table_name, date_str, now_ms],
        )

    @classmethod
    async def sync_day_vision(
        cls,
        symbol: str,
        day_dt: datetime,
        db,
        tmp_dir=None,
        only_perpetual: bool = False,
    ) -> bool:
        """
        Sincroniza un dia completo UTC de Deribit en DuckDB (estilo Binance Vision),
        registrando el avance en `vision_sync_log` y deduplicando por PRIMARY KEY.
        """
        currency = symbol.upper().replace("USDT", "")
        day_utc = day_dt.replace(hour=0, minute=0, second=0, microsecond=0, tzinfo=timezone.utc)
        date_str = day_utc.strftime("%Y-%m-%d")
        day_start_ms = int(day_utc.timestamp() * 1000)
        day_end_ms = day_start_ms + 86_400_000 - 1

        age_days = (datetime.now(timezone.utc) - day_utc).days
        con = db.con
        cls._ensure_vision_log(con)
        db_type = getattr(db, "db_type", "futures").lower()

        if db_type == "futures":
            trades_done = cls._is_vision_synced(con, "trades", date_str)
            liqs_done = cls._is_vision_synced(con, "liquidations", date_str)
            if trades_done and liqs_done:
                return True

            data = await cls.fetch_historical_futures_trades_and_liquidations(
                start_ts=day_start_ms,
                end_ts=day_end_ms,
                currency=currency,
                only_perpetual=only_perpetual,
                use_history=True,
            )
            # Fallback al host principal para dias muy recientes si history va con retraso
            if not data["trades"] and age_days <= 5:
                data = await cls.fetch_historical_futures_trades_and_liquidations(
                    start_ts=day_start_ms,
                    end_ts=day_end_ms,
                    currency=currency,
                    only_perpetual=only_perpetual,
                    use_history=False,
                )

            if not data["trades"]:
                return False

            try:
                con.execute("BEGIN TRANSACTION;")
                con.executemany(
                    """
                    INSERT INTO trades (symbol, price, qty, quoteQty, timestamp, taker)
                    VALUES (?, ?, ?, ?, ?, ?)
                    ON CONFLICT DO NOTHING;
                    """,
                    data["trades"],
                )
                if data["liquidations"]:
                    con.executemany(
                        """
                        INSERT INTO liquidations (symbol, side, liquidation_type, price, qty, quoteQty, timestamp)
                        VALUES (?, ?, ?, ?, ?, ?, ?)
                        ON CONFLICT DO NOTHING;
                        """,
                        data["liquidations"],
                    )
                cls._mark_vision_synced(con, "trades", date_str)
                cls._mark_vision_synced(con, "liquidations", date_str)
                con.execute("COMMIT;")
            except Exception:
                con.execute("ROLLBACK;")
                raise

            return True

        if db_type == "options":
            if cls._is_vision_synced(con, "trades", date_str):
                return True

            rows = await cls.fetch_historical_options_trades(
                start_ts=day_start_ms,
                end_ts=day_end_ms,
                currency=currency,
                use_history=True,
            )
            if not rows and age_days <= 5:
                rows = await cls.fetch_historical_options_trades(
                    start_ts=day_start_ms,
                    end_ts=day_end_ms,
                    currency=currency,
                    use_history=False,
                )

            if not rows:
                return False

            try:
                con.execute("BEGIN TRANSACTION;")
                con.executemany(
                    """
                    INSERT INTO trades (id, timestamp, symbol, price, qty, quoteQty, side, block)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT DO NOTHING;
                    """,
                    rows,
                )
                cls._mark_vision_synced(con, "trades", date_str)
                con.execute("COMMIT;")
            except Exception:
                con.execute("ROLLBACK;")
                raise

            return True

        return False