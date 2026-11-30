# Crypto Miner — Entorno Local

Pipeline local para centralizar, ingestar, verificar y analizar datos de mercado (**Binance Futures, Spot, Options** y **Deribit Options**) en **DuckDB**. 

Gestiona de forma integrada:
- Sincronización transaccional con las VMs remotas (`sync`).
- Descarga histórica y backfill reanudable desde Binance Vision (`vision`).
- Puesta al día completa en un solo comando (`uptodate`).
- Diagnóstico de huecos (*gaps*) directamente sobre los `timestamp` reales en DuckDB (`gaps`).
- Ejecución opcional de *workers* en vivo en local vía Docker Compose (`live`).

---

## Estructura Completa del Proyecto

```text
crypto-miner/
├── local_cli.py                # CLI principal: sync | vision | uptodate | gaps | live
├── docker-compose.yml          # Definición de servicios y perfiles (binance / deribit)
├── Dockerfile                  # Imagen Docker para los workers en vivo
├── requirements.txt            # Dependencias de Python para el entorno local
├── .env                        # Variables locales (SSH, IPs y rutas de VMs) [ignorado por Git]
├── .gitignore                  # Exclusiones de Git (datos, logs, credenciales, venv)
├── README.md                   # Documentación del entorno local
│
├── local_ingest/               # Pipeline de ingesta y sincronización local
│   ├── vm_sync.py              # Pull por rsync + orquestación + borrado remoto seguro vía SSH
│   ├── importer.py             # Validación gzip/JSON, esquema explícito DuckDB e ingesta idempotente
│   └── vision_runner.py        # Runner de históricos de Binance Vision (días, uptodate y backfill)
│
├── core/                       # Módulos base compartidos
│   ├── db.py                   # DB_Manager (DuckDB, get_missing_days, reset_vision_day, get_day_gaps_summary)
│   ├── writer.py               # StreamWriter (.jsonl.gz) y esquemas de tablas para modo live
│   ├── lifecycle.py            # WorkerLifecycle (arranque y cierre limpio de workers)
│   ├── logger.py               # Configuración de logs rotativos (logs/collector.log)
│   ├── restClient.py           # Cliente HTTP asíncrono base
│   ├── routines.py             # RoutineManager (snapshots periódicos y rutinas de mantenimiento)
│   └── wsClient.py             # Cliente WebSocket asíncrono base
│
├── markets/                    # Clientes de exchange y definiciones de tablas DuckDB
│   ├── deribit/                # Clientes REST/WS de Deribit (reutiliza esquema de Options_DB)
│   ├── futures/                # futuresDB.py y clientes REST/WS de Binance Futures
│   ├── options/                # optionsDB.py y clientes REST/WS de Binance Options
│   └── spot/                   # spotDB.py y clientes REST/WS de Binance Spot
│
├── workers/                    # Workers de recolección en tiempo real
│   ├── deribit_worker.py       # Worker en vivo para superficie de opciones de Deribit
│   ├── futures_worker.py       # Worker en vivo para Binance Futures
│   ├── options_worker.py       # Worker en vivo para Binance Options
│   └── spot_worker.py          # Worker en vivo para Binance Spot
│
├── tests/                      # Validadores y pruebas por mercado
│   ├── base_validator.py       # Utilidades base de validación
│   ├── test_deribit.py         # Pruebas de Deribit
│   ├── test_futures.py         # Pruebas de Futures
│   ├── test_options.py         # Pruebas de Options
│   └── test_spot.py            # Pruebas de Spot
│
├── analytics/                  # Scripts y notebooks de análisis sobre DuckDB
│
└── [Carpetas generadas en ejecución — ignoradas por Git]
    ├── data/                   # Bases de datos DuckDB (data/<exchange>/<SYMBOL>/*.db) y temporales
    ├── imports/raw/            # Staging temporal de descarga desde VMs (asia/ y usa/)
    ├── exports/                # Volcados .jsonl.gz generados en modo live local
    ├── logs/                   # Archivos de log rotativos (collector.log)
    └── venv/                   # Entorno virtual de Python
```

---

## Configuración Inicial

### 1. Entorno virtual e instalación de dependencias
```bash
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

### 2. Configuración del archivo `.env`
Crea un archivo `.env` en la raíz del proyecto con las credenciales SSH y rutas de las VMs:

```env
SSH_KEY="$HOME/.ssh/id_ed25519"

VM_ASIA_USER="live-miner-asia"
VM_ASIA_IP="TU_IP_VM_ASIA"
VM_ASIA_PATH="/home/live-miner-asia/crypto-miner/exports"

VM_USA_USER="live-miner-asia"
VM_USA_IP="TU_IP_VM_USA"
VM_USA_PATH="/home/live-miner-asia/crypto-miner/exports"
```

*Si tu llave privada SSH tiene passphrase, cárgala antes de ejecutar `sync` o `uptodate`:*
```bash
eval "$(ssh-agent -s)"
ssh-add ~/.ssh/id_ed25519
```

### 3. Preparar directorios locales y permisos de Docker
Crea las carpetas con tu usuario local antes de levantar contenedores para evitar que Docker las cree como `root`:
```bash
mkdir -p data exports imports logs
```
En `docker-compose.yml`, asegúrate de tener `user: "1000:1000"` dentro de cada servicio.

---

## Guía de Comandos (`local_cli.py`)

Todos los pipelines se ejecutan desde la raíz del proyecto con el entorno virtual activo (`source venv/bin/activate`).

### 1. Pipeline `sync` (VMs → Staging → DuckDB → Limpieza)
Ejecuta un flujo transaccional en 3 fases:
1. **Pull (`rsync`)**: Descarga `.jsonl.gz` desde `exports/` de cada VM excluyendo `*.tmp`.
2. **Ingesta y verificación**: Comprueba la integridad física gzip/JSON, lee el esquema explícito desde DuckDB (`DESCRIBE`), inserta con `ON CONFLICT DO NOTHING`, valida el conteo exacto de filas y registra el archivo en `ingested_files`.
3. **Limpieza selectiva**: Elimina en local y en la VM **únicamente** los archivos que pasaron la verificación.

| Parámetro | Descripción |
| :--- | :--- |
| `--vm {asia,usa}` | Filtra una o varias VMs concretas (se puede repetir). Por defecto sincroniza ambas. |
| `--dry-run` | Descarga, ingesta y verifica en DuckDB **sin borrar** archivos ni en local ni en las VMs. |

```bash
# Simulación segura sin borrar archivos (recomendado para pruebas)
python local_cli.py sync --dry-run

# Sincronización completa de ambas VMs (Asia y USA) con limpieza
python local_cli.py sync

# Sincronizar solo la VM de Asia (Binance)
python local_cli.py sync --vm asia

# Sincronizar solo la VM de USA (Deribit) en modo dry-run
python local_cli.py sync --vm usa --dry-run
```

---

### 2. Pipeline `vision` (Históricos de Binance Vision)
Descarga archivos diarios oficiales de Binance Vision (Futures y Spot) directamente a tus bases de datos DuckDB locales.

| Parámetro | Por defecto | Descripción |
| :--- | :--- | :--- |
| `--symbol` | `BTC` | Activo subyacente (ej. `BTC`, `ETH`). |
| `--days` | `3` | Número de días hacia atrás a descargar (o valor inicial si la DB está vacía en `--uptodate`). |
| `--market {futures,spot}` | Ambos | Filtra un mercado concreto (se puede repetir). |
| `--uptodate` | `False` | Calcula `MAX(timestamp)` en las tablas reales y descarga todos los días faltantes hasta ayer. |
| `--backfill` | `False` | Descarga indefinidamente hacia atrás desde `MIN(timestamp)`. Reanudable con `Ctrl + C`. |
| `--max-empty-days` | `7` | Días consecutivos sin datos en Binance Vision para detener automáticamente el `--backfill`. |

> **Nota sobre `--backfill`:** Al reanudar, purga de forma atómica el día más antiguo presente en la DB (`reset_vision_day`) y lo vuelve a descargar íntegro para garantizar que no queden días cortados por interrupciones previas.

```bash
# Descargar los últimos 3 días de BTC (Futures y Spot)
python local_cli.py vision

# Descargar los últimos 10 días de ETH solo en Futures
python local_cli.py vision --symbol ETH --days 10 --market futures

# Rellenar automáticamente desde el último día en DB hasta ayer
python local_cli.py vision --symbol BTC --uptodate

# Rellenar solo Spot hasta ayer (si la DB está vacía, baja 14 días)
python local_cli.py vision --symbol BTC --market spot --uptodate --days 14

# Backfill histórico indefinido hacia atrás (Futures y Spot)
python local_cli.py vision --symbol BTC --backfill

# Backfill solo de Futures deteniéndose tras 10 días seguidos sin datos
python local_cli.py vision --symbol BTC --market futures --backfill --max-empty-days 10
```

---

### 3. Pipeline `uptodate` (Sincronización VMs + Vision al día)
Encadena `sync` (ambas VMs) seguido de `vision --uptodate` en un solo comando.

| Parámetro | Por defecto | Descripción |
| :--- | :--- | :--- |
| `--symbol` | `BTC` | Activo subyacente para Binance Vision. |
| `--days` | `7` | Días a descargar si la base de datos de Vision está vacía. |
| `--market {futures,spot}` | Ambos | Filtra mercados de Vision. |
| `--dry-run` | `False` | Aplica `--dry-run` a la fase `sync` (no borra archivos en VMs ni local). |

```bash
# Poner todo el entorno local al día (VMs + Binance Vision BTC)
python local_cli.py uptodate --symbol BTC

# Poner al día sin borrar archivos en las VMs
python local_cli.py uptodate --symbol BTC --dry-run

# Poner al día solo Futures en Vision tras sincronizar VMs
python local_cli.py uptodate --symbol BTC --market futures
```

---

### 4. Pipeline `gaps` (Diagnóstico de huecos en DuckDB)
Analiza los `timestamp` reales de cada tabla de datos en DuckDB (sin depender de logs intermedios) y agrupa los días UTC faltantes consecutivos en rangos legibles.

| Parámetro | Por defecto | Descripción |
| :--- | :--- | :--- |
| `--symbol` | `BTC` | Activo subyacente. |
| `--exchange {binance,deribit}` | `binance` | Exchange a inspeccionar. |
| `--market {futures,spot,options}` | Todos | Filtra uno o varios mercados (en `deribit` siempre usa `options`). |
| `--table` | `None` | Filtra una tabla específica (ej. `trades`, `funding_rate`, `top_orderbook`). |

```bash
# Resumen de gaps de todos los mercados de Binance BTC
python local_cli.py gaps --symbol BTC

# Resumen de gaps de Deribit BTC
python local_cli.py gaps --symbol BTC --exchange deribit

# Revisar solo la tabla trades de Binance Futures BTC
python local_cli.py gaps --symbol BTC --market futures --table trades
```

---

### 5. Pipeline `live` (Recolección en tiempo real en local)
Levanta o detiene limpiamente los *workers* en vivo en tu máquina local reutilizando los perfiles de `docker-compose.yml`.

| Parámetro | Descripción |
| :--- | :--- |
| `--exchange {binance,deribit}` | **Obligatorio.** Perfil de Docker Compose a levantar o detener. |
| `--stop` | Detiene el contenedor con timeout de 20s para volcar buffers pendientes antes de cerrar. |

```bash
# Levantar worker en vivo de Binance en local
python local_cli.py live --exchange binance

# Detener limpiamente el worker de Binance
python local_cli.py live --exchange binance --stop

# Levantar / detener worker en vivo de Deribit
python local_cli.py live --exchange deribit
python local_cli.py live --exchange deribit --stop
```

---

## Comandos Útiles y Solución de Problemas

### Conexión SSH directa a las VMs
```bash
# VM Asia (Binance)
ssh -i ~/.ssh/id_ed25519 live-miner-asia@<IP_ASIA>

# VM USA (Deribit)
ssh -i ~/.ssh/id_ed25519 live-miner-asia@<IP_USA>
```

### Error `PermissionError` en `logs/collector.log` o carpetas con candado
Ocurre si un contenedor Docker anterior creó directorios como `root`. Recupera la propiedad con:
```bash
sudo chown -R $USER:$USER logs exports data imports
```

### `+0/N filas` en la tabla `options` durante `sync`
Es el comportamiento esperado: la tabla `options` almacena el catálogo de contratos activos (clave primaria `symbol`). `ON CONFLICT DO NOTHING` descarta los contratos ya existentes y solo suma filas cuando se listan nuevos *strikes* o vencimientos.

### Comprobación rápida de filas en DuckDB
```bash
python -c "import duckdb; con = duckdb.connect('data/binance/BTC/options_data.db', read_only=True); print(con.execute('SELECT COUNT(*) FROM options').fetchone()[0])"
```