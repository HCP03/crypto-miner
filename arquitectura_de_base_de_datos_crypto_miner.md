# Contexto de Arquitectura de Base de Datos: `crypto-miner`

Este documento describe la arquitectura real y actual de almacenamiento en **DuckDB** del proyecto `crypto-miner`, incluyendo la estructura de archivos `.db`, el esquema exacto de todas las tablas con sus tipos de columna, las tablas de control, las tablas analíticas derivadas y las diferencias de rellenado (`NULL`) entre **Binance** y **Deribit**.

---

## 1. Motor, Distribución de Archivos y Reglas Operativas

* **Motor:** **DuckDB** (ejecutado exclusivamente en el entorno **local**; las VMs de Oracle Cloud solo generan `.jsonl.gz`).
* **Restricciones de recursos (Anti-OOM):** Toda conexión o script local sobre DuckDB debe configurar:
  ```sql
  SET memory_limit = '2GB';
  SET threads = 2;
  SET temp_directory = 'data/tmp';
  ```
* **Organización en disco (`data/<exchange>/<asset>/<market>_data.db`):**
  ```text
  data/
  ├── binance/
  │   └── BTC/
  │       ├── futures_data.db
  │       ├── spot_data.db          # Incluye tablas raw + tablas analíticas/velas derivadas
  │       └── options_data.db
  └── deribit/
      ├── BTC/
      │   ├── futures_data.db
      │   ├── spot_data.db
      │   └── options_data.db
      └── ETH/
          ├── futures_data.db
          ├── spot_data.db
          └── options_data.db
  ```
* **Convención temporal:**
  * En tablas *raw* de ingesta, los timestamps son `BIGINT` en **Unix Epoch milisegundos** (convertibles con `epoch_ms(timestamp)`).
  * En tablas analíticas derivadas (`candles_1_day`, `candles_1_hour`, `candles_4_hour`, `log_return`, `rolling_log`, `z_ttf`), la columna temporal `candle` es de tipo `TIMESTAMP`.

---

## 2. Tablas de Control (Comunes a las Bases de Datos)

Estas tablas gestionan la idempotencia de la ingesta live (`local_cli.py sync`) y el relleno histórico (`local_cli.py vision --fill-gaps`).

### `ingested_files`
Registra cada archivo `.jsonl.gz` descargado de las VMs e ingestado con éxito para evitar duplicados antes de borrarlo en remoto. *(Presente en las bases activas con ingesta live).*
* `filename`: `VARCHAR`
* `table_name`: `VARCHAR`
* `file_rows`: `BIGINT`
* `inserted_rows`: `BIGINT`
* `ingested_at`: `BIGINT`

### `vision_sync_log`
Registra qué días y tablas ya han sido sincronizados desde Binance Vision. *(Presente en todas las `.db` por esquema unificado, aunque solo aplica operativamente a Binance).*
* `table_name`: `VARCHAR`
* `date_str`: `VARCHAR`
* `synced_at`: `BIGINT`

---

## 3. Esquema de `futures_data.db`
*(Presente en `binance/BTC`, `deribit/BTC` y `deribit/ETH`)*

### `trades`
* `price`: `DOUBLE`
* `qty`: `DOUBLE`
* `quoteQty`: `DOUBLE`
* `timestamp`: `BIGINT`
* `taker`: `INTEGER`

### `liquidations`
* `side`: `INTEGER` *(En Binance: `1` = `SELL` / Long liquidado, `-1` = `BUY` / Short liquidado)*
* `order_type`: `VARCHAR`
* `price`: `DOUBLE`
* `average_price`: `DOUBLE`
* `qty`: `DOUBLE`
* `filled_qty`: `DOUBLE`
* `timestamp`: `BIGINT`

### `funding_rate`
* `lastFundingRate`: `DOUBLE`
* `timestamp`: `BIGINT`

### `open_interest`
* `openInterest`: `DOUBLE`
* `timestamp`: `BIGINT`
* `oi_value`: `DOUBLE`
* `ls_ratio_global`: `DOUBLE`
* `ls_ratio_top_acc`: `DOUBLE`
* `ls_ratio_top_pos`: `DOUBLE`

### `ob_depth`
* `timestamp`: `BIGINT`
* `percentage`: `DOUBLE`
* `depth`: `DOUBLE`
* `notional`: `DOUBLE`

### `ob_diff`
* `timestamp`: `BIGINT`
* `prevUpdateId`: `BIGINT`
* `finalUpdateId`: `BIGINT`
* `bids`: `DOUBLE[][]` *(Lista de pares `[precio, cantidad]`)*
* `asks`: `DOUBLE[][]` *(Lista de pares `[precio, cantidad]`)*

### `ob_snapshot`
* `timestamp`: `BIGINT`
* `lastUpdateId`: `BIGINT`
* `bids`: `DOUBLE[][]`
* `asks`: `DOUBLE[][]`

---

## 4. Esquema de `spot_data.db`
*(Presente en `binance/BTC`, `deribit/BTC` y `deribit/ETH`)*

### Tablas Raw (presentes en Binance y Deribit)

#### `trades`
* `price`: `DOUBLE`
* `qty`: `DOUBLE`
* `quoteQty`: `DOUBLE`
* `timestamp`: `BIGINT`
* `taker`: `INTEGER`

#### `ob_diff`
* `timestamp`: `BIGINT`
* `lastUpdateId`: `BIGINT`
* `firstUpdateId`: `BIGINT`
* `bids`: `DOUBLE[][]`
* `asks`: `DOUBLE[][]`

#### `ob_snapshot`
* `timestamp`: `BIGINT`
* `lastUpdateId`: `BIGINT`
* `bids`: `DOUBLE[][]`
* `asks`: `DOUBLE[][]`

### Tablas Analíticas y Derivadas (solo en `data/binance/BTC/spot_data.db`)

#### `candles_1_day`, `candles_1_hour`, `candles_4_hour`
*(Las tres comparten exactamente el mismo esquema)*
* `candle`: `TIMESTAMP`
* `open`: `DOUBLE`
* `high`: `DOUBLE`
* `low`: `DOUBLE`
* `close`: `DOUBLE`
* `volume`: `DOUBLE`
* `contracts`: `DOUBLE`
* `taker_buy_vol`: `DOUBLE`
* `taker_sell_vol`: `DOUBLE`
* `taker_delta`: `DOUBLE`
* `taker_buy_contracts`: `DOUBLE`
* `taker_sell_contracts`: `DOUBLE`
* `taker_delta_contracts`: `DOUBLE`

#### `candles_volume_dinamic`
Velas construidas por umbral dinámico de volumen.
* `start_timestamp`: `BIGINT`
* `end_timestamp`: `BIGINT`
* `open`: `DOUBLE`
* `high`: `DOUBLE`
* `low`: `DOUBLE`
* `close`: `DOUBLE`
* `volume`: `DOUBLE`
* `contracts`: `DOUBLE`
* `taker_buy_vol`: `DOUBLE`
* `taker_sell_vol`: `DOUBLE`
* `taker_delta`: `DOUBLE`
* `taker_buy_contracts`: `DOUBLE`
* `taker_sell_contracts`: `DOUBLE`
* `taker_delta_contracts`: `DOUBLE`
* `active_threshold`: `DOUBLE`

#### `daily_thresholds`
* `day_start_ms`: `BIGINT`
* `active_threshold`: `DOUBLE`

#### `log_return`
* `candle`: `TIMESTAMP`
* `log_return`: `DOUBLE`
* `regimen`: `INTEGER`

#### `rolling_log`
* `candle`: `TIMESTAMP`
* `rolling_log`: `DOUBLE`
* `regimen`: `INTEGER`

#### `z_ttf`
* `candle`: `TIMESTAMP`
* `z_ttf`: `DOUBLE`
* `regimen`: `INTEGER`

---

## 5. Esquema de `options_data.db`
*(Presente en `binance/BTC`, `deribit/BTC` y `deribit/ETH`)*

### `options`
Catálogo de contratos activos/históricos.
* `symbol`: `VARCHAR`
* `expiration_ts`: `BIGINT`
* `expiration_date`: `VARCHAR`
* `strike_price`: `DOUBLE`
* `option_type`: `VARCHAR`

### `griegas`
* `symbol`: `VARCHAR`
* `markPrice`: `DOUBLE`
* `bidIV`: `DOUBLE`
* `askIV`: `DOUBLE`
* `markIV`: `DOUBLE`
* `delta`: `DOUBLE`
* `theta`: `DOUBLE`
* `gamma`: `DOUBLE`
* `vega`: `DOUBLE`
* `highPriceLimit`: `DOUBLE`
* `lowPriceLimit`: `DOUBLE`
* `riskFreeInterest`: `DOUBLE`
* `timestamp`: `BIGINT`

### `oi`
* `symbol`: `VARCHAR`
* `timestamp`: `BIGINT`
* `sumOpenInterest`: `DOUBLE`
* `sumOpenInterestUsd`: `DOUBLE`

### `top_orderbook`
Superficie consolidada de top-of-book, volatilidad implícita, griegas y liquidez por contrato.
* `symbol`: `VARCHAR`
* `timestamp`: `BIGINT`
* `updateId`: `BIGINT`
* `bids`: `DOUBLE[][]`
* `asks`: `DOUBLE[][]`
* `bid_iv`: `DOUBLE`
* `ask_iv`: `DOUBLE`
* `mark_iv`: `DOUBLE`
* `mark_price`: `DOUBLE`
* `underlying_price`: `DOUBLE`
* `delta`: `DOUBLE`
* `gamma`: `DOUBLE`
* `vega`: `DOUBLE`
* `theta`: `DOUBLE`
* `open_interest`: `DOUBLE`
* `volume_24h`: `DOUBLE`

### `trades`
* `id`: `BIGINT`
* `timestamp`: `BIGINT`
* `symbol`: `VARCHAR`
* `price`: `DOUBLE`
* `qty`: `DOUBLE`
* `quoteQty`: `DOUBLE`
* `side`: `INTEGER`
* `block`: `VARCHAR`

---

## 6. Diferencias entre Binance y Deribit (Campos `NULL` y Esquema Unificado)

El sistema utiliza **un único esquema unificado** diseñado originalmente a partir de las respuestas de **Binance** para todas las bases (`futures_data.db`, `spot_data.db`, `options_data.db`), independientemente del exchange. Debido a que la API de **Deribit** no expone los mismos campos ni los mismos endpoints que Binance, **es completamente normal y esperado encontrar columnas en `NULL` o tablas vacías en las `.db` de Deribit**:

1. **Ratios Long/Short y Métricas de Profundidad en `futures_data.db`:**
   * En `open_interest`, las columnas `ls_ratio_global`, `ls_ratio_top_acc` y `ls_ratio_top_pos` son métricas específicas de Binance Futures; en Deribit quedan en `NULL`.
   * La tabla `ob_depth` (profundidad agregada por porcentaje) corresponde a las métricas de Binance Futures y no tiene equivalente directo en Deribit.
2. **Liquidaciones (`futures_data.db -> liquidations`):**
   * Binance ofrece un stream dedicado (`@forceOrder`) con `order_type`, `average_price`, `filled_qty`, etc.
   * Deribit **no** tiene un stream público dedicado de liquidaciones (vienen etiquetadas dentro del feed de trades), por lo que en Deribit esta tabla puede estar vacía o con campos específicos de orden en `NULL`.
3. **Límites de precio e interés en `options_data.db -> griegas`:**
   * `highPriceLimit`, `lowPriceLimit` y `riskFreeInterest` provienen de la respuesta de griegas de Binance Options; en Deribit estos campos quedan en `NULL` cuando no existen en el payload del ticker/griegas.
4. **Identificadores de actualización en Orderbooks (`ob_diff`, `ob_snapshot`, `top_orderbook`):**
   * Campos como `firstUpdateId`, `prevUpdateId`, `finalUpdateId`, `lastUpdateId` o `updateId` siguen la convención de secuencia de Binance; en Deribit pueden quedar en `NULL` o mapearse a `change_id` / `prev_change_id` según el parser.
5. **Block Trades (`options_data.db -> trades.block`):**
   * En Deribit, `block` captura el identificador de *Block Trades* institucionales cuando aplica (y es `NULL` en trades normales). En Binance, este campo suele permanecer en `NULL`.
6. **Sincronización histórica (`vision_sync_log`):**
   * Solo se puebla en Binance (Binance Vision). En Deribit la tabla existe por compatibilidad de esquema pero no se utiliza para Vision.

---

## 7. Reglas para la IA al Consultar o Modificar estas Bases

1. **No asumir que un `NULL` en Deribit es un bug:** Verificar siempre si el campo es nativo de Binance bajo el esquema unificado.
2. **Respetar los tipos de tiempo:** Usar `epoch_ms(timestamp)` en tablas *raw* (`BIGINT`) y operaciones directas de fecha en tablas derivadas (`TIMESTAMP`).
3. **Tablas exclusivamente live:** `liquidations`, `ob_diff` y `ob_snapshot` no existen en Binance Vision y se excluyen del relleno automático de huecos.
4. **Límites de memoria:** Evitar `SELECT *` sin filtros sobre `ob_diff` y `ob_snapshot` (contienen arrays anidados `DOUBLE[][]` de gran volumen) y respetar `memory_limit = '2GB'` y `threads = 2`.