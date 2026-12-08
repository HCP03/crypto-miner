import gzip
import json
import os
import re
from datetime import datetime, timezone
from pathlib import Path
import duckdb

from markets.futures.futuresDB import futures_DB
from markets.spot.spotDB import Spot_DB
from markets.options.optionsDB import Options_DB

FNAME_RE = re.compile(
    r"^(?P<underlying>[A-Za-z0-9]+)_(?P<db_type>futures|options|spot)_(?P<table>.+?)_\d{8}_\d{6}\.jsonl\.gz$",
    re.IGNORECASE,
)


def _validate_gzip_jsonl(fpath: Path) -> int:
    """Lee el .jsonl.gz completo para asegurar que no esta truncado ni corrupto. Devuelve num de lineas."""
    if fpath.stat().st_size == 0:
        raise ValueError("Archivo vacio (0 bytes)")

    line_count = 0
    with gzip.open(fpath, "rt", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            json.loads(line)
            line_count += 1
    return line_count


def _ensure_ingested_log(con: duckdb.DuckDBPyConnection):
    con.execute("""
        CREATE TABLE IF NOT EXISTS ingested_files (
            filename VARCHAR PRIMARY KEY,
            table_name VARCHAR,
            file_rows BIGINT,
            inserted_rows BIGINT,
            ingested_at BIGINT
        );
    """)


def _get_table_columns(con: duckdb.DuckDBPyConnection, table_name: str) -> set[str]:
    tables = {r[0].lower() for r in con.execute("SHOW TABLES;").fetchall()}
    if table_name.lower() not in tables:
        return set()
    return {r[0] for r in con.execute(f"DESCRIBE {table_name};").fetchall()}


def _ensure_deribit_schemas(con: duckdb.DuckDBPyConnection, db_type: str):
    """
    Alinea las tablas de Deribit con EXCHANGE_SCHEMAS['deribit'] de core/writer.py
    evitando columnas forzadas a NULL que solo existen en Binance.
    """
    if db_type == "options":
        con.execute("""
            CREATE TABLE IF NOT EXISTS block_rfq_trades (
                id BIGINT,
                timestamp BIGINT,
                combo_id VARCHAR,
                direction VARCHAR,
                amount DOUBLE,
                price DOUBLE,
                mark_price DOUBLE,
                legs VARCHAR,
                hedge VARCHAR,
                index_prices VARCHAR
            );
        """)
        griegas_cols = _get_table_columns(con, "griegas")
        for col in ("highPriceLimit", "lowPriceLimit", "riskFreeInterest"):
            if col in griegas_cols:
                con.execute(f'ALTER TABLE griegas DROP COLUMN "{col}";')

    elif db_type == "futures":
        # open_interest: elimina ratios L/S exclusivos de Binance sin perder datos
        oi_cols = _get_table_columns(con, "open_interest")
        for col in ("ls_ratio_global", "ls_ratio_top_acc", "ls_ratio_top_pos"):
            if col in oi_cols:
                con.execute(f'ALTER TABLE open_interest DROP COLUMN "{col}";')

        # trades: añade symbol (recrea limpio si la tabla esta vacia)
        trades_cols = _get_table_columns(con, "trades")
        if "symbol" not in trades_cols:
            if trades_cols:
                cnt = con.execute("SELECT COUNT(*) FROM trades;").fetchone()[0]
                if cnt > 0:
                    raise RuntimeError(
                        "deribit futures.trades tiene filas con el esquema antiguo (sin 'symbol'). "
                        "Migra manualmente antes de ingestar."
                    )
                con.execute("DROP TABLE trades;")
            con.execute("""
                CREATE TABLE trades (
                    symbol VARCHAR,
                    price DOUBLE,
                    qty DOUBLE,
                    quoteQty DOUBLE,
                    timestamp BIGINT,
                    taker INTEGER
                );
            """)

        # liquidations: usa esquema nativo de Deribit (symbol, side, liquidation_type, price, qty, quoteQty, timestamp)
        liq_cols = _get_table_columns(con, "liquidations")
        if "liquidation_type" not in liq_cols:
            if liq_cols:
                cnt = con.execute("SELECT COUNT(*) FROM liquidations;").fetchone()[0]
                if cnt > 0:
                    raise RuntimeError(
                        "deribit futures.liquidations tiene filas con el esquema antiguo. "
                        "Migra manualmente antes de ingestar."
                    )
                con.execute("DROP TABLE liquidations;")
            con.execute("""
                CREATE TABLE liquidations (
                    symbol VARCHAR,
                    side INTEGER,
                    liquidation_type VARCHAR,
                    price DOUBLE,
                    qty DOUBLE,
                    quoteQty DOUBLE,
                    timestamp BIGINT
                );
            """)


def _open_db(exchange: str, underlying: str, db_type: str):
    os.environ["DATA_DIR"] = os.getenv("DATA_DIR", "data")
    os.environ["EXCHANGE"] = exchange.lower()
    if db_type == "options":
        return Options_DB(underlying=underlying)
    if db_type == "futures":
        return futures_DB(underlying=underlying)
    if db_type == "spot":
        return Spot_DB(symbol=underlying)
    raise ValueError(f"db_type no soportado: {db_type}")


def ingest_directory(exchange: str, import_dir: str | Path) -> tuple[list[Path], list[Path]]:
    """
    Ingesta todos los .jsonl.gz de `import_dir` en DuckDB para `exchange` ('binance' o 'deribit').
    Devuelve (verified_files, failed_files).
    """
    folder = Path(import_dir)
    files = sorted(folder.glob("*.jsonl.gz"))
    if not files:
        print(f"[IMPORT {exchange.upper()}] No hay archivos .jsonl.gz en {folder}")
        return [], []

    verified: list[Path] = []
    failed: list[Path] = []
    open_dbs: dict[tuple[str, str], object] = {}

    try:
        for fpath in files:
            m = FNAME_RE.match(fpath.name)
            if not m:
                print(f"[SKIP] Nombre no reconocido: {fpath.name}")
                failed.append(fpath)
                continue

            underlying = m.group("underlying").upper()
            db_type = m.group("db_type").lower()
            table_name = m.group("table").lower()

            # 1. Validacion fisica del gzip + JSON
            try:
                expected_rows = _validate_gzip_jsonl(fpath)
            except Exception as e:
                print(f"[ERROR] Archivo corrupto/truncado ({fpath.name}): {e}")
                failed.append(fpath)
                continue

            # 2. Abrir o reutilizar conexion DuckDB
            db_key = (underlying, db_type)
            if db_key not in open_dbs:
                db_inst = _open_db(exchange, underlying, db_type)
                _ensure_ingested_log(db_inst.con)
                if exchange.lower() == "deribit":
                    _ensure_deribit_schemas(db_inst.con, db_type)
                open_dbs[db_key] = db_inst
            db_inst = open_dbs[db_key]
            con = db_inst.con

            # Si ya fue ingestado previamente, lo marcamos como verificado para poder limpiarlo
            already = con.execute(
                "SELECT 1 FROM ingested_files WHERE filename = ? LIMIT 1;", [fpath.name]
            ).fetchone()
            if already:
                print(f"[OK-DUP] Ya ingestado previamente: {fpath.name}")
                verified.append(fpath)
                continue

            if expected_rows == 0:
                verified.append(fpath)
                continue

            # 3. Construir esquema explicito desde DuckDB
            desc = con.execute(f"DESCRIBE {table_name};").fetchall()
            cols_struct = ", ".join(f"'{r[0]}': '{r[1]}'" for r in desc)
            cols_select = ", ".join(f'"{r[0]}"' for r in desc)
            has_unique_key = any(bool(r[3]) for r in desc)
            conflict_clause = "ON CONFLICT DO NOTHING" if has_unique_key else ""

            safe_path = str(fpath.resolve()).replace("'", "''")
            read_expr = (
                f"read_json('{safe_path}', format='newline_delimited', "
                f"columns={{{cols_struct}}})"
            )

            # 4. Ingesta transaccional + verificacion de conteo
            try:
                con.execute("BEGIN TRANSACTION;")
                read_count = con.execute(f"SELECT COUNT(*) FROM {read_expr};").fetchone()[0]
                if read_count != expected_rows:
                    raise RuntimeError(
                        f"Discrepancia de filas: archivo={expected_rows}, duckdb={read_count}"
                    )

                before = con.execute(f"SELECT COUNT(*) FROM {table_name};").fetchone()[0]
                con.execute(
                    f"""
                    INSERT INTO {table_name} ({cols_select})
                    SELECT {cols_select} FROM {read_expr}
                    {conflict_clause};
                    """
                )
                after = con.execute(f"SELECT COUNT(*) FROM {table_name};").fetchone()[0]
                inserted = max(0, after - before)

                now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
                con.execute(
                    "INSERT INTO ingested_files VALUES (?, ?, ?, ?, ?);",
                    [fpath.name, table_name, expected_rows, inserted, now_ms],
                )
                con.execute("COMMIT;")

                print(
                    f"[OK] {exchange}.{underlying}.{db_type}.{table_name}: "
                    f"+{inserted:,}/{expected_rows:,} filas ({fpath.name})"
                )
                verified.append(fpath)
            except Exception as e:
                try:
                    con.execute("ROLLBACK;")
                except Exception:
                    pass
                print(f"[ERROR] Fallo ingesta {fpath.name}: {e}")
                failed.append(fpath)
    finally:
        for db_inst in open_dbs.values():
            db_inst.close()

    return verified, failed