# Crypto Miner — Entorno VM (Recolector en Vivo)

Entorno ligero diseñado para ejecutarse 24/7 en máquinas virtuales (GCP Asia / USA) mediante **Docker Compose**.

A diferencia del entorno local, las VMs **no mantienen bases de datos DuckDB**: los *workers* capturan eventos en tiempo real (WebSockets + snapshots REST) y los vuelcan periódicamente mediante `StreamWriter` en archivos comprimidos `.jsonl.gz` dentro de `exports/`, listos para ser descargados, validados y purgados desde el CLI local (`local_cli.py sync`).

## Estructura de Archivos (Rama `refactor_vm`)

```
crypto-miner/
├── Dockerfile                  # Imagen ligera de Python para ejecutar el worker seleccionado
├── docker-compose.yml          # Perfiles `binance` y `deribit` controlados por WORKER_MODULE
├── requirements-vm.txt         # Dependencias mínimas necesarias en la VM (sin DuckDB)
├── .gitignore                  # Exclusiones de Git (exports, logs, .env, __pycache__)
├── README.md                   # Documentación de despliegue y operación en VM
│
├── core/                       # Módulos base compartidos
│   ├── writer.py               # StreamWriter: buffers en memoria y volcado atómico a .jsonl.gz
│   ├── lifecycle.py            # WorkerLifecycle: arranque y cierre limpio (flush en SIGTERM)
│   ├── logger.py               # Logs rotativos en logs/collector.log y salida estándar
│   ├── restClient.py           # Cliente HTTP asíncrono base
│   ├── routines.py             # RoutineManager: tareas periódicas (snapshots de contratos, etc.)
│   └── wsClient.py             # Cliente WebSocket asíncrono con reconexión automática
│
├── markets/                    # Parsers y clientes REST/WS por exchange y mercado
│   ├── deribit/                # Clientes REST/WS de Deribit (mapeo al esquema de opciones)
│   ├── futures/                # Clientes REST/WS de Binance Futures
│   ├── options/                # Clientes REST/WS de Binance Options
│   └── spot/                   # Clientes REST/WS de Binance Spot
│
├── workers/                    # Puntos de entrada ejecutados por Docker según WORKER_MODULE
│   ├── binance_worker.py       # Worker unificado de Binance (Futures, Spot y Options)
│   └── deribit_worker.py       # Worker de superficie de opciones de Deribit
│
└── [Carpetas generadas en ejecución — montadas como volúmenes Docker]
    ├── exports/                # Archivos .jsonl.gz listos para sincronizar (ignora *.tmp)
    └── logs/                   # Logs rotativos del contenedor (collector.log)




```

## Despliegue Inicial en una VM

### 1. Clonar la rama (clon superficial para ahorrar disco)

```
cd ~
git clone --depth 1 -b refactor_vm https://github.com/HCP03/crypto-miner.git
cd crypto-miner




```

### 2. Crear carpetas de volúmenes con tu usuario

Es importante crearlas **antes** de levantar Docker para evitar que el contenedor las genere como `root` y bloquee permisos al sincronizar por `rsync`/SSH:

```
mkdir -p exports logs




```

## Operación con Docker Compose

Los contenedores se gestionan mediante **perfiles** (`--profile binance` en la VM de Asia y `--profile deribit` en la VM de USA).

### 1. Compilar y levantar el recolector en segundo plano

```
# VM Asia (Binance)
docker compose --profile binance up -d --build

# VM USA (Deribit)
docker compose --profile deribit up -d --build




```

### 2. Parar el recolector limpiamente

Se recomienda pasar `--timeout 20` para dar tiempo a `WorkerLifecycle` y `StreamWriter` a volcar los buffers pendientes a `exports/` antes de cerrar el proceso:

```
# VM Asia (Binance)
docker compose --profile binance down --timeout 20

# VM USA (Deribit)
docker compose --profile deribit down --timeout 20




```

### 3. Reiniciar sin recompilar

```
# VM Asia (Binance)
docker compose --profile binance restart

# VM USA (Deribit)
docker compose --profile deribit restart




```

### 4. Comprobar estado y consumo de recursos

```
# Ver contenedores activos
docker compose --profile binance ps
docker compose --profile deribit ps

# Monitorizar CPU y RAM en tiempo real (Ctrl + C para salir)
docker stats




```

## Consulta de Logs y Verificación de Volcados

### Logs en tiempo real de Docker Compose

```
# Ver las últimas 50 líneas y seguir en vivo (VM Asia - Binance)
docker compose --profile binance logs -f --tail 50

# Ver las últimas 50 líneas y seguir en vivo (VM USA - Deribit)
docker compose --profile deribit logs -f --tail 50

# Ver logs con marcas de tiempo
docker compose --profile binance logs -f -t --tail 50

# Filtrar solo los volcados a disco ([FLUSH]) o errores
docker compose --profile binance logs --tail 200 | grep -E "FLUSH|ERROR|WARNING"




```

### Logs en archivo rotativo

```
tail -f ~/crypto-miner/logs/collector.log




```

### Comprobar archivos generados en `exports/`

```
# Listar los últimos archivos .jsonl.gz generados y su tamaño
ls -lh ~/crypto-miner/exports/ | tail -n 20

# Ver espacio total ocupado por exports/
du -sh ~/crypto-miner/exports/




```

*(Mientras un archivo se está escribiendo tiene extensión `.tmp`; al terminar se renombra atómicamente a `.jsonl.gz` para que `rsync` nunca descargue archivos a medias).*

## Actualizar Código en la VM

Cuando subas cambios a la rama `refactor_vm`:

```
cd ~/crypto-miner
git pull origin refactor_vm

# Recompilar y relanzar (elige el perfil de la VM)
docker compose --profile binance up -d --build
# o
docker compose --profile deribit up -d --build




```

## Mantenimiento y Solución de Problemas

### Revisar espacio en disco

```
df -h
du -sh ~/crypto-miner/* 2>/dev/null | sort -hr




```

### Liberar espacio en disco (Docker, Snap, apt y journald)

Si el disco de la VM supera el 80 % de uso:

```
# 1. Limpiar imágenes y caché antigua de Docker
docker system prune -f

# 2. Eliminar revisiones viejas de Snap y caché
sudo snap list --all | awk '/disabled/{print $1, $3}' | while read snapname revision; do sudo snap remove "$snapname" --revision="$revision"; done
sudo rm -rf /var/lib/snapd/cache/*

# 3. Limpiar caché de apt y logs del sistema
sudo apt-get clean
sudo journalctl --vacuum-size=50M




```

### Corregir permisos si `exports/` o `logs/` pertenecen a `root`

Si el pipeline `local_cli.py sync` falla al borrar archivos remotos por permisos:

```
sudo chown -R $USER:$USER ~/crypto-miner/exports ~/crypto-miner/logs




```