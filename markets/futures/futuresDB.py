import os
from core.db import DB_Manager


class futures_DB(DB_Manager):
    def __init__(self, underlying: str):
        super().__init__(underlying, db_type="futures")

    def _is_deribit(self) -> bool:
        ex = getattr(self, "exchange", os.getenv("EXCHANGE", "binance"))
        return str(ex).lower() == "deribit"

    def _get_table_columns(self, table_name: str) -> set[str]:
        tables = {r[0].lower() for r in self.con.execute("SHOW TABLES;").fetchall()}
        if table_name.lower() not in tables:
            return set()
        return {r[0] for r in self.con.execute(f"DESCRIBE {table_name};").fetchall()}

    def create_tables(self):
        if self._is_deribit():
            self._create_deribit_tables()
            return

        # 1. Liquidaciones (Binance WS + Vision)
        self.con.execute(
            """
            CREATE TABLE IF NOT EXISTS liquidations(
                side INTEGER,
                order_type VARCHAR,
                price DOUBLE,
                average_price DOUBLE,
                qty DOUBLE,
                filled_qty DOUBLE,
                timestamp BIGINT,
                PRIMARY KEY(timestamp, side, price)
            );"""
        )

        # 2. Open Interest (Binance REST + Vision metrics)
        self.con.execute(
            """
            CREATE TABLE IF NOT EXISTS open_interest (
                openInterest DOUBLE,
                timestamp BIGINT,
                oi_value DOUBLE,
                ls_ratio_global DOUBLE,
                ls_ratio_top_acc DOUBLE,
                ls_ratio_top_pos DOUBLE,
                PRIMARY KEY (timestamp)
            );"""
        )

        # 3. Funding Rate
        self.con.execute(
            """
            CREATE TABLE IF NOT EXISTS funding_rate (
                lastFundingRate DOUBLE,
                timestamp BIGINT,
                PRIMARY KEY (timestamp)
            );"""
        )

        # 4. Trades (taker: 1 compra taker, -1 venta taker)
        self.con.execute(
            """
            CREATE TABLE IF NOT EXISTS trades (
                price DOUBLE,
                qty DOUBLE,
                quoteQty DOUBLE,
                timestamp BIGINT,
                taker INTEGER,
                PRIMARY KEY (timestamp, price, qty, taker)
            );"""
        )

        # 5. Orderbook Snapshots y Diffs
        self.con.execute(
            """
            CREATE TABLE IF NOT EXISTS ob_diff (
                timestamp BIGINT,
                prevUpdateId BIGINT,
                finalUpdateId BIGINT,
                bids DOUBLE[][],
                asks DOUBLE[][],
                PRIMARY KEY(timestamp, prevUpdateId, finalUpdateId)
            );"""
        )

        self.con.execute(
            """
            CREATE TABLE IF NOT EXISTS ob_snapshot (
                timestamp BIGINT,
                lastUpdateId BIGINT,
                bids DOUBLE[][],
                asks DOUBLE[][],
                PRIMARY KEY(timestamp, lastUpdateId)
            );"""
        )

        # 6. Orderbook BookDepth (Binance Vision)
        self.con.execute(
            """
            CREATE TABLE IF NOT EXISTS ob_depth (
                timestamp BIGINT,
                percentage DOUBLE,
                depth DOUBLE,
                notional DOUBLE,
                PRIMARY KEY(timestamp, percentage)
            );"""
        )

    def _create_deribit_tables(self):
        # 1. Liquidaciones nativas de Deribit (embebidas en trades.future)
        liq_cols = self._get_table_columns("liquidations")
        if liq_cols and "liquidation_type" not in liq_cols:
            cnt = self.con.execute("SELECT COUNT(*) FROM liquidations;").fetchone()[0]
            if cnt > 0:
                raise RuntimeError(
                    "deribit futures.liquidations tiene filas con el esquema antiguo. Migra manualmente."
                )
            self.con.execute("DROP TABLE liquidations;")

        self.con.execute(
            """
            CREATE TABLE IF NOT EXISTS liquidations (
                symbol VARCHAR,
                side INTEGER,
                liquidation_type VARCHAR,
                price DOUBLE,
                qty DOUBLE,
                quoteQty DOUBLE,
                timestamp BIGINT,
                PRIMARY KEY (symbol, timestamp, side, liquidation_type, price, qty)
            );"""
        )

        # 2. Open Interest sin ratios L/S exclusivos de Binance
        self.con.execute(
            """
            CREATE TABLE IF NOT EXISTS open_interest (
                openInterest DOUBLE,
                timestamp BIGINT,
                oi_value DOUBLE,
                PRIMARY KEY (timestamp)
            );"""
        )
        oi_cols = self._get_table_columns("open_interest")
        for col in ("ls_ratio_global", "ls_ratio_top_acc", "ls_ratio_top_pos"):
            if col in oi_cols:
                self.con.execute(f'ALTER TABLE open_interest DROP COLUMN "{col}";')

        # 3. Funding Rate
        self.con.execute(
            """
            CREATE TABLE IF NOT EXISTS funding_rate (
                lastFundingRate DOUBLE,
                timestamp BIGINT,
                PRIMARY KEY (timestamp)
            );"""
        )

        # 4. Trades de futuros con symbol (perpetuo + vencimientos datados)
        trades_cols = self._get_table_columns("trades")
        if trades_cols and "symbol" not in trades_cols:
            cnt = self.con.execute("SELECT COUNT(*) FROM trades;").fetchone()[0]
            if cnt > 0:
                raise RuntimeError(
                    "deribit futures.trades tiene filas con el esquema antiguo (sin 'symbol'). Migra manualmente."
                )
            self.con.execute("DROP TABLE trades;")

        self.con.execute(
            """
            CREATE TABLE IF NOT EXISTS trades (
                symbol VARCHAR,
                price DOUBLE,
                qty DOUBLE,
                quoteQty DOUBLE,
                timestamp BIGINT,
                taker INTEGER,
                PRIMARY KEY (symbol, timestamp, price, qty, taker)
            );"""
        )

        # 5. Orderbook (compatibilidad)
        self.con.execute(
            """
            CREATE TABLE IF NOT EXISTS ob_diff (
                timestamp BIGINT,
                prevUpdateId BIGINT,
                finalUpdateId BIGINT,
                bids DOUBLE[][],
                asks DOUBLE[][],
                PRIMARY KEY(timestamp, prevUpdateId, finalUpdateId)
            );"""
        )

        self.con.execute(
            """
            CREATE TABLE IF NOT EXISTS ob_snapshot (
                timestamp BIGINT,
                lastUpdateId BIGINT,
                bids DOUBLE[][],
                asks DOUBLE[][],
                PRIMARY KEY(timestamp, lastUpdateId)
            );"""
        )