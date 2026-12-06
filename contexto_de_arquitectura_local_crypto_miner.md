# Contexto de Arquitectura: `crypto-miner`

Este documento divide la arquitectura y estructura de código del proyecto `crypto-miner` en sus dos ramas operativas —**Rama VM (Captura Live)** y **Rama Local (Ingesta y DuckDB)**— para contextualizar rápidamente sesiones de desarrollo, debugging o análisis de datos.

---

## 1. Visión General del Pipeline

El sistema separa estrictamente la **captura en vivo** (en VMs ligeras sin base de datos) del **almacenamiento y análisis** (en local con DuckDB):

1. **Rama VM (Oracle Cloud - OCI):** Dos VMs independientes (Binance y Deribit) ejecutan workers en Docker que escriben eventos en streaming a archivos `.jsonl.gz` mediante `StreamWriter`.
2. **Rama Local (Portátil):** Descarga los `.jsonl.gz` cerrados vía `rsync` sobre SSH (`local_cli.py sync`), los ingesta en DuckDB, limpia los archivos procesados en las VMs y rellena huecos históricos desde Binance Vision (`local_cli.py vision --fill-gaps`).

---

## 2. Rama VM: Captura Live (Oracle Cloud - OCI)

Esta rama corre exclusivamente dentro de contenedores Docker en las dos VMs de Oracle Cloud (`ASIA` para Binance, `USA` para Deribit). **No utiliza DuckDB.**

### Estructura de carpetas y archivos (VM)

```text
crypto-miner/
├── docker-compose.yml           # Servicios Docker con perfiles ["binance"] y ["deribit"]
├── Dockerfile                   # Imagen base de los workers
├── .env                         # Flags opcionales (UNDERLYING, ENABLE_FUTURES/SPOT/OPTIONS)
│
├── core/                        # Infraestructura compartida por los workers
│   ├── wsClient.py              # Cliente WebSocket base (reconexión, read_timeout, subscribe_msg)
│   ├── restClient.py            # Cliente REST base
│   ├── writer.py                # StreamWriter (buffer en memoria, *.tmp -> *.jsonl.gz, auto_flush_loop)
│   ├── lifecycle.py             # WorkerLifecycle (gestión de tareas asyncio y cierre limpio)
│   ├── routines.py              # RoutineManager (periodic_snapshot_loop)
│   └── logger.py                # Configuración de logging (get_logger)
│
├── workers/                     # Puntos de entrada ejecutados en Docker
│   ├── binance_worker.py        # Worker unificado Binance (Futures, Spot, Options + SurfaceStateCache)
│   └── deribit_worker.py        # Worker live de Deribit
│
├── markets/                     # Clientes y parsers por mercado/exchange
│   ├── futures/
│   │   └── wsFutures.py         # WSFutures (liquidaciones, aggTrade, depth; usa /market/ws/)
│   ├── spot/
│   │   ├── wsSpot.py            # WSspot (stream_diff_ob)
│   │   └── restSpot.py          # RestSpot (fetch_orderbook snapshot)
│   └── options/
│       ├── wsOptions.py         # WSOptions (griegas, trades, book depth por chunks)
│       └── restOptions.py       # RestOptions (contracts, griegas, OI, tickers 24h)
│
└── [Volúmenes montados en VM]
    ├── exports/                 # Salida de StreamWriter (*.tmp activos y *.jsonl.gz cerrados)
    └── logs/                    # Logs del contenedor
```

### Qué archivo revisar en la Rama VM

| Si quieres modificar o depurar... | Revisa estos archivos |
| :--- | :--- |
| **Streams o parsers de Binance Futures** (liquidaciones, URLs `fstream`) | `markets/futures/wsFutures.py` |
| **Streams o snapshots de Binance Spot** | `markets/spot/wsSpot.py`, `markets/spot/restSpot.py` |
| **Superficie de opciones, throttling o contratos activos** | `workers/binance_worker.py` (`SurfaceStateCache`), `markets/options/` |
| **Activación de mercados o intervalos de snapshot** | `workers/binance_worker.py`, `docker-compose.yml` |
| **Reconexiones, timeouts de inactividad o `SUBSCRIBE` WS** | `core/wsClient.py` |
| **Rotación de `.tmp` a `.jsonl.gz`, flush o formato de salida** | `core/writer.py` |
| **Permisos de volúmenes, UID/GID o despliegue** | `docker-compose.yml`, `Dockerfile` |

### Detalles críticos de la Rama VM

* **Usuario y permisos en OCI (`1001:1001`):** El usuario del sistema en las VMs de Oracle es `ubuntu` con UID/GID `1001:1001` (no `1000:1000`). En `docker-compose.yml` ambos servicios usan `user: "${UID:-1001}:${GID:-1001}"` para que `ubuntu` pueda borrar los `.jsonl.gz` en la fase de limpieza. `rsync` está instalado manualmente en ambas VMs.
* **Endpoint de Binance Futures (`fstream`):** Los streams públicos requieren la ruta **`/market/ws/`** (ej. `wss://fstream.binance.com/market/ws/btcusdt@forceOrder`). La ruta clásica `/ws/` conecta en silencio y provoca timeouts.
* **Liquidaciones (`parse_liquidations`):** Codifica `side` como `1` (`SELL`, Long liquidado) y `-1` (`BUY`, Short liquidado).
* **Escritura segura (`StreamWriter`):** Escribe en `exports/*.tmp` y al rotar (o al hacer `docker compose down`) cierra el archivo como `exports/*.jsonl.gz`.

---

## 3. Rama Local: Ingesta, DuckDB y Binance Vision

Esta rama corre en el portátil local. Se encarga de traer los datos de las VMs, consolidarlos en DuckDB y completar el histórico.

### Estructura de carpetas y archivos (Local)

```text
crypto-miner/
├── local_cli.py                 # CLI principal (sync, vision --fill-gaps, etc.)
├── .env                         # Credenciales SSH e IPs/rutas de las VMs de Oracle
│
├── local_ingest/                # Módulos de sincronización, ingesta DuckDB y Binance Vision
│   ├── vm_sync.py               # Pipeline 3 fases: rsync pull -> ingesta DuckDB -> rm remoto por SSH
│   └── ...                      # Esquemas DuckDB, ingesta de .jsonl.gz y relleno de huecos Vision
│
└── [Directorios de datos locales]
    ├── imports/raw/
    │   ├── asia/                # Staging local donde rsync descarga los .jsonl.gz de Binance
    │   └── usa/                 # Staging local donde rsync descarga los .jsonl.gz de Deribit
    ├── data/                    # Bases de datos DuckDB y directorio temporal (temp_directory)
    └── logs/                    # Logs de ejecuciones locales
```

### Qué archivo revisar en la Rama Local

| Si quieres modificar o depurar... | Revisa estos archivos |
| :--- | :--- |
| **Descarga `rsync`, llaves SSH o borrado remoto en VMs** | `local_ingest/vm_sync.py`, `.env` |
| **Comandos CLI, flags (`--dry-run`, `--vm`, `--fill-gaps`)** | `local_cli.py` |
| **Ingesta en DuckDB, idempotencia (`ingested_files`) o esquemas** | `local_ingest/` |
| **Límites de memoria DuckDB o detección de gaps en Vision** | `local_cli.py`, `local_ingest/` |

### Detalles críticos de la Rama Local

* **Flujo de `python local_cli.py sync` (`local_ingest/vm_sync.py`):**
  1. **Pull:** `rsync -avz --include=*.jsonl.gz --exclude=*.tmp --exclude=*` desde `/home/ubuntu/crypto-miner/exports/` hacia `imports/raw/<target>/`.
  2. **Ingesta:** Inserta los `.jsonl.gz` en DuckDB y registra cada archivo en `ingested_files` para evitar duplicados.
  3. **Limpieza:** Borra por SSH (`rm -f`) en la VM únicamente los `.jsonl.gz` ingeridos con éxito.
* **Relleno histórico (`python local_cli.py vision --fill-gaps`):** Ignora explícitamente las tablas estrictamente *live* que no existen en Binance Vision (`liquidations`, `ob_diff`, `ob_snapshot`).
* **Límites de DuckDB (anti-OOM):** Configurado con `memory_limit='2GB'`, `threads=2` y `temp_directory` en disco.
* **Variables de entorno locales (`.env`):**
  ```env
  SSH_KEY="/home/sy/.ssh/id_ed25519"

  VM_ASIA_USER="ubuntu"
  VM_ASIA_IP="<IP_VM_OCI_BINANCE>"
  VM_ASIA_PATH="/home/ubuntu/crypto-miner/exports"

  VM_USA_USER="ubuntu"
  VM_USA_IP="<IP_VM_OCI_DERIBIT>"
  VM_USA_PATH="/home/ubuntu/crypto-miner/exports"
  ```

---

## 4. Reglas y Restricciones Globales

* **Separación estricta:** No introducir DuckDB en la Rama VM ni lógica de captura live en la Rama Local.
* **Endpoint `fstream`:** Mantener siempre `/market/ws/` en `markets/futures/wsFutures.py`.
* **Permisos OCI:** Mantener `user: "${UID:-1001}:${GID:-1001}"` en `docker-compose.yml`.
* **Memoria local:** Respetar `memory_limit`, `threads` y `temp_directory` en cualquier nuevo script de DuckDB.