import atexit
import duckdb as db
import os
import asyncio
from collections import defaultdict
from datetime import datetime
from core.logger import get_logger
from datetime import datetime, timedelta, timezone

class DB_Manager:
    def __init__(self, underlying: str, db_type: str):
        self.MIN_VALID_TS_MS = int(datetime(2017, 1, 1, tzinfo=timezone.utc).timestamp() * 1000) #para la descarga de vision, 2017 qye es cuando se fundó binance
        self.underlying = underlying.upper()
        self.db_type = db_type
        self.log = get_logger(f"{self.db_type.upper()}-{self.underlying}")

        self.data_dir = os.getenv("DATA_DIR", "data")
        self.exchange = os.getenv("EXCHANGE", "binance").lower()
        self.log = get_logger(f"{self.db_type.upper()}-{self.exchange.upper()}-{self.underlying}")

        base_path = f"{self.data_dir}/{self.exchange}/{self.underlying}"
        self.DB_path = f"{base_path}/{db_type}_data.db"
        os.makedirs(base_path, exist_ok=True)

        self.con = db.connect(self.DB_path)
        self.con = db.connect(self.DB_path)
        self.con.execute("PRAGMA memory_limit='2GB';")
        self.con.execute("PRAGMA threads=2;")
        os.makedirs(f"{self.data_dir}/tmp_duckdb", exist_ok=True)
        self.con.execute(f"PRAGMA temp_directory='{self.data_dir}/tmp_duckdb';")

        self._buffers = defaultdict(list)
        self._minute_counts = defaultdict(int)
        self._closed = False
        self._init_control_tables()
        self.create_tables()
        atexit.register(self.close)
    
    def _init_control_tables(self):
        """Tabla interna para registrar que dias de Binance Vision ya fueron procesados."""
        self.con.execute("""
            CREATE TABLE IF NOT EXISTS vision_sync_log (
                table_name VARCHAR,
                date_str VARCHAR,
                synced_at BIGINT,
                PRIMARY KEY (table_name, date_str)
            );
        """)

    def create_tables(self):
        pass

    def execute_query(self, query: str, table_name: str = None):
        if table_name:
            before = self.con.execute(f"SELECT COUNT(*) FROM {table_name};").fetchone()[0]
            self.con.execute(query)
            after = self.con.execute(f"SELECT COUNT(*) FROM {table_name};").fetchone()[0]
            added = max(0, after - before)
            if added > 0:
                self._minute_counts[table_name] += added
        else:
            self.con.execute(query)

    def insert_many(self, table_name: str, data_list: list[tuple]):
        if not data_list:
            return
        num_columns = len(data_list[0])
        placeholders = ", ".join(["?"] * num_columns)

        query = f"INSERT INTO {table_name} VALUES ({placeholders}) ON CONFLICT DO NOTHING;"
        self.con.executemany(query, data_list)
        self._minute_counts[table_name] += len(data_list)

    def get_last_ts(self, table_name: str):
        result = self.con.execute(f"SELECT MAX(timestamp) FROM {table_name};").fetchone()
        return result[0] if result else None

    # ==========================================================
    #        CONTROL DE INGESTA DIARIA (BINANCE VISION)
    # ==========================================================
    def is_day_ingested(self, table_name: str, date_obj: datetime) -> bool:
        date_str = date_obj.strftime("%Y-%m-%d")
        query = "SELECT 1 FROM vision_sync_log WHERE table_name = ? AND date_str = ? LIMIT 1;"
        return self.con.execute(query, [table_name, date_str]).fetchone() is not None

    def mark_day_ingested(self, table_name: str, date_obj: datetime):
        date_str = date_obj.strftime("%Y-%m-%d")
        now_ms = int(datetime.now().timestamp() * 1000)
        self.con.execute(
            "INSERT INTO vision_sync_log VALUES (?, ?, ?) ON CONFLICT DO NOTHING;",
            [table_name, date_str, now_ms]
        )

    # ==========================================================
    #        BUFFER PARA WEBSOCKETS (SOLO TUPLAS NATIVAS)
    # ==========================================================
    def make_ws_handler(self, table_name: str, batch_size: int = 50):
        """Genera un callback para WSClient.fetch que acumula tuplas y las inserta con insert_many."""
        def _handler(parsed_data):
            if parsed_data is not None:
                if isinstance(parsed_data, list):
                    self._buffers[table_name].extend(parsed_data)
                else:
                    self._buffers[table_name].append(parsed_data)
                if len(self._buffers[table_name]) >= batch_size:
                    self.flush_table(table_name)
        return _handler

    def flush_table(self, table_name: str):
        if self._buffers[table_name]:
            batch = self._buffers[table_name][:]
            self._buffers[table_name].clear()
            self.insert_many(table_name, batch)

    def flush_all(self):
        for table_name in list(self._buffers.keys()):
            self.flush_table(table_name)

    async def auto_flush_loop(self, interval: int = 5):
        cycles = 0
        while True:
            await asyncio.sleep(interval)
            self.flush_all()
            cycles += 1

            if cycles % 12 == 0:
                if self._minute_counts:
                    stats = " | ".join([f"{tbl}: +{cnt:,}" for tbl, cnt in sorted(self._minute_counts.items())])
                    self.log.info(f"STATUS 1m -> {stats}")
                    self._minute_counts.clear()
                else:
                    self.log.info("STATUS 1m -> En espera de nuevos eventos (0 filas en el ultimo min)")

            if cycles >= 180:
                try:
                    self.con.execute("FORCE CHECKPOINT;")
                    self.con.execute("CHECKPOINT;")
                    self.log.debug("CHECKPOINT ejecutado en DuckDB.")
                except Exception:
                    pass
                cycles = 0

            trigger_file = f"{self.data_dir}/{self.exchange}/{self.underlying}/EXPORT_{self.db_type.upper()}"
            if os.path.exists(trigger_file):
                try:
                    os.remove(trigger_file)
                    self.export_incremental_parquet(export_dir=f"exports/{self.exchange}/{self.underlying}")
                except Exception as e:
                    self.log.error(f"Error exportando Parquet: {e}")

    def export_incremental_parquet(self, export_dir: str = "exports"):
        """
        Exporta en caliente (sin parar los WebSockets) todas las filas nuevas de cada tabla
        a archivos Parquet comprimidos con ZSTD, guardando el ultimo timestamp exportado.
        """
        os.makedirs(export_dir, exist_ok=True)
        self.con.execute("""
            CREATE TABLE IF NOT EXISTS export_log (
                table_name VARCHAR PRIMARY KEY,
                last_exported_ts BIGINT
            );
        """)

        tables = [
            r[0] for r in self.con.execute("SHOW TABLES;").fetchall()
            if r[0] not in ("vision_sync_log", "export_log")
        ]

        now_tag = datetime.now().strftime("%Y%m%d_%H%M%S")

        for table in tables:
            cols = [r[0] for r in self.con.execute(f"DESCRIBE {table};").fetchall()]
            out_file = os.path.join(export_dir, f"{self.underlying}_{self.db_type}_{table}_{now_tag}.parquet")

            if "timestamp" not in cols:
                self.con.execute(f"COPY {table} TO '{out_file}' (FORMAT PARQUET, COMPRESSION ZSTD);")
                continue

            res = self.con.execute("SELECT last_exported_ts FROM export_log WHERE table_name = ?;", [table]).fetchone()
            last_ts = res[0] if res else 0
            max_ts = self.get_last_ts(table)

            if max_ts and max_ts > last_ts:
                self.con.execute(f"""
                    COPY (
                        SELECT * FROM {table} 
                        WHERE timestamp > {last_ts} AND timestamp <= {max_ts}
                    ) TO '{out_file}' (FORMAT PARQUET, COMPRESSION ZSTD);
                """)
                self.con.execute(
                    "INSERT OR REPLACE INTO export_log VALUES (?, ?);",
                    [table, max_ts]
                )
                print(f"[EXPORT] {self.db_type}.{table} exportado ({last_ts} -> {max_ts}) -> {out_file}", flush=True)

    def close(self):
        if getattr(self, "_closed", False):
            return
        self._closed = True
        try:
            self.flush_all()
            self.con.execute("FORCE CHECKPOINT;")
            self.con.execute("CHECKPOINT;")
        except Exception as e:
            self.log.error(f"Error en FORCE CHECKPOINT al cerrar: {e}")
        finally:
            try:
                self.con.close()
                self.log.info("Base de datos cerrada y .wal consolidado.")
            except Exception:
                pass

    def _get_timestamp_tables(self, table_name: str | None = None) -> list[str]:
        """Devuelve las tablas de datos que tienen columna `timestamp`."""
        control_tables = {"vision_sync_log", "export_log", "ingested_files"}
        candidates = (
            [table_name]
            if table_name
            else [
                r[0]
                for r in self.con.execute("SHOW TABLES;").fetchall()
                if r[0] not in control_tables
            ]
        )

        valid = []
        for tbl in candidates:
            cols = [r[0] for r in self.con.execute(f"DESCRIBE {tbl};").fetchall()]
            if "timestamp" in cols:
                valid.append(tbl)
        return valid

    def get_missing_days(
        self,
        default_days: int = 7,
        table_name: str | None = None,
        include_gaps: bool = False,
    ) -> list[datetime]:
        """
        Devuelve las fechas UTC pendientes hasta ayer mirando las tablas reales.
        - include_gaps=False: rapido, solo desde MAX(timestamp)+1 hasta ayer (para --uptodate).
        - include_gaps=True: escanea desde MIN(timestamp) hasta ayer e incluye huecos internos (para --fill-gaps).
        """
        today = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
        yesterday = today - timedelta(days=1)
        tables = self._get_timestamp_tables(table_name)

        if not include_gaps:
            max_dates: list[datetime] = []
            for tbl in tables:
                res = self.con.execute(
                    f"SELECT MAX(timestamp) FROM {tbl} WHERE timestamp >= 1483228800000;"
                ).fetchone()
                if res and res[0] is not None:
                    dt = datetime.fromtimestamp(res[0] / 1000.0, tz=timezone.utc).replace(
                        hour=0, minute=0, second=0, microsecond=0
                    )
                    max_dates.append(dt)

            start_date = (min(max_dates) + timedelta(days=1)) if max_dates else (today - timedelta(days=default_days))
            dates = []
            cur = start_date
            while cur <= yesterday:
                dates.append(cur)
                cur += timedelta(days=1)
            return dates

        missing_set: set[datetime] = set()
        for tbl in tables:
            rows = self.con.execute(
                f"""
                SELECT DISTINCT (timestamp // 86400000) AS day_idx
                FROM {tbl}
                WHERE timestamp >= 1483228800000;
                """
            ).fetchall()
            present_days = {r[0] for r in rows if r[0] is not None}
            if not present_days:
                continue

            min_day = min(present_days)
            yesterday_idx = int(yesterday.timestamp() // 86400)
            max_day = max(max(present_days), yesterday_idx)

            for day_idx in range(min_day, max_day + 1):
                if day_idx not in present_days:
                    missing_set.add(datetime.fromtimestamp(day_idx * 86400, tz=timezone.utc))

        return sorted(missing_set)

    def get_oldest_ingested_day(self, table_name: str | None = None) -> datetime | None:
        """Devuelve la fecha UTC mas antigua mirando MIN(timestamp) valido (>= 2017 en ms)."""
        min_dates: list[datetime] = []
        for tbl in self._get_timestamp_tables(table_name):
            res = self.con.execute(
                f"SELECT MIN(timestamp) FROM {tbl} WHERE timestamp >= {self.MIN_VALID_TS_MS};"
            ).fetchone()
            if res and res[0] is not None:
                dt = datetime.fromtimestamp(res[0] / 1000.0, tz=timezone.utc).replace(
                    hour=0, minute=0, second=0, microsecond=0
                )
                min_dates.append(dt)

        return min(min_dates) if min_dates else None
    
    def reset_vision_day(self, date_obj: datetime, table_name: str | None = None):
        """Elimina los datos de un dia UTC concreto en las tablas reales (y limpia vision_sync_log)."""
        date_str = date_obj.strftime("%Y-%m-%d")
        day_start = date_obj.replace(hour=0, minute=0, second=0, microsecond=0, tzinfo=timezone.utc)
        start_ms = int(day_start.timestamp() * 1000)
        end_ms = int((day_start + timedelta(days=1)).timestamp() * 1000)

        tables = self._get_timestamp_tables(table_name)

        self.con.execute("BEGIN TRANSACTION;")
        try:
            for tbl in tables:
                self.con.execute(
                    f"DELETE FROM {tbl} WHERE timestamp >= ? AND timestamp < ?;",
                    [start_ms, end_ms],
                )
            self.con.execute("DELETE FROM vision_sync_log WHERE date_str = ?;", [date_str])
            self.con.execute("COMMIT;")
            self.log.info(f"[VISION RESET] Dia {date_str} limpiado ({len(tables)} tablas) para re-descarga.")
        except Exception:
            self.con.execute("ROLLBACK;")
            raise

    def get_day_gaps_summary(
        self,
        table_name: str | None = None,
        up_to_yesterday: bool = True,
        from_vision_log: bool = False,
        verbose: bool = True,
    ) -> dict[str, dict]:
        """
        Analiza huecos (gaps) de dias UTC por tabla y agrupa los dias faltantes consecutivos en rangos.
        - from_vision_log=True: consulta `vision_sync_log` (muy rapido, ideal para Binance Vision).
        - from_vision_log=False: consulta directamente `timestamp` en cada tabla (ideal para live/Deribit).
        """
        today = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
        yesterday = today - timedelta(days=1)

        if from_vision_log:
            if table_name:
                tables = [table_name]
            else:
                tables = [
                    r[0]
                    for r in self.con.execute(
                        "SELECT DISTINCT table_name FROM vision_sync_log ORDER BY table_name;"
                    ).fetchall()
                ]
        else:
            if table_name:
                tables = [table_name]
            else:
                tables = [
                    r[0]
                    for r in self.con.execute("SHOW TABLES;").fetchall()
                    if r[0] not in ("vision_sync_log", "export_log", "ingested_files")
                ]

        summary: dict[str, dict] = {}

        for tbl in tables:
            if from_vision_log:
                rows = self.con.execute(
                    "SELECT DISTINCT date_str FROM vision_sync_log WHERE table_name = ? ORDER BY date_str;",
                    [tbl],
                ).fetchall()
                present_strs = {r[0] for r in rows if r[0]}
            else:
                cols = [r[0] for r in self.con.execute(f"DESCRIBE {tbl};").fetchall()]
                if "timestamp" not in cols:
                    continue
                rows = self.con.execute(
                    f"""
                    SELECT DISTINCT (timestamp // 86400000) AS day_idx
                    FROM {tbl}
                    WHERE timestamp >= {self.MIN_VALID_TS_MS};
                    """
                ).fetchall()
                present_strs = {
                    datetime.fromtimestamp(r[0] * 86400, tz=timezone.utc).strftime("%Y-%m-%d")
                    for r in rows
                    if r[0] is not None
                }

            if not present_strs:
                summary[tbl] = {
                    "min_date": None,
                    "max_date": None,
                    "present_days": 0,
                    "missing_days": 0,
                    "gaps": [],
                }
                continue

            sorted_dates = sorted(
                datetime.strptime(d, "%Y-%m-%d").replace(tzinfo=timezone.utc)
                for d in present_strs
            )
            start_dt = sorted_dates[0]
            end_dt = max(sorted_dates[-1], yesterday) if up_to_yesterday else sorted_dates[-1]

            missing: list[datetime] = []
            cur = start_dt
            while cur <= end_dt:
                if cur.strftime("%Y-%m-%d") not in present_strs:
                    missing.append(cur)
                cur += timedelta(days=1)

            # Agrupar dias faltantes consecutivos en rangos (inicio, fin, num_dias)
            gaps: list[str] = []
            if missing:
                run_start = missing[0]
                run_prev = missing[0]
                for d in missing[1:]:
                    if (d - run_prev).days == 1:
                        run_prev = d
                    else:
                        count = (run_prev - run_start).days + 1
                        gaps.append(
                            f"{run_start:%Y-%m-%d}"
                            if count == 1
                            else f"{run_start:%Y-%m-%d} -> {run_prev:%Y-%m-%d} ({count}d)"
                        )
                        run_start = run_prev = d
                count = (run_prev - run_start).days + 1
                gaps.append(
                    f"{run_start:%Y-%m-%d}"
                    if count == 1
                    else f"{run_start:%Y-%m-%d} -> {run_prev:%Y-%m-%d} ({count}d)"
                )

            summary[tbl] = {
                "min_date": start_dt.strftime("%Y-%m-%d"),
                "max_date": sorted_dates[-1].strftime("%Y-%m-%d"),
                "present_days": len(present_strs),
                "missing_days": len(missing),
                "gaps": gaps,
            }

        if verbose:
            mode = "VISION_LOG" if from_vision_log else "RAW_TABLES"
            print(f"\n=== GAPS SUMMARY [{self.exchange.upper()} {self.underlying} {self.db_type}] ({mode}) ===")
            if not summary:
                print("  (Sin tablas con registros)")
            for tbl, info in summary.items():
                if not info["min_date"]:
                    print(f"  - {tbl}: sin datos")
                    continue
                status = "COMPLETO" if info["missing_days"] == 0 else f"FALTAN {info['missing_days']}d"
                print(
                    f"  - {tbl}: {info['min_date']} .. {info['max_date']} "
                    f"({info['present_days']}d presentes | {status})"
                )
                if info["gaps"]:
                    print(f"      Gaps: {', '.join(info['gaps'])}")

        return summary