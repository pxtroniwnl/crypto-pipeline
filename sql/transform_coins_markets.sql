-- Transformación (la "T" del ELT): de staging cruda a tabla analítica tipada.
--
-- CREATE OR REPLACE reconstruye la tabla entera en cada ejecución:
-- idempotente por construcción — sin estado que gestionar ni duplicados
-- posibles. Válido mientras el volumen lo permita; con millones de filas
-- se pasaría a un patrón incremental.
--
-- JSON_VALUE devuelve siempre STRING (o NULL si la ruta no existe);
-- los CAST son los que fijan el tipo analítico de cada columna.

CREATE OR REPLACE TABLE crypto.coins_markets AS
SELECT
  JSON_VALUE(coin, '$.id')                                            AS coin_id,
  JSON_VALUE(coin, '$.symbol')                                        AS symbol,
  JSON_VALUE(coin, '$.name')                                          AS name,
  CAST(JSON_VALUE(coin, '$.current_price') AS FLOAT64)                AS usd_price,
  CAST(JSON_VALUE(coin, '$.market_cap') AS FLOAT64)                   AS market_cap,
  CAST(JSON_VALUE(coin, '$.market_cap_rank') AS INT64)                AS market_cap_rank,
  CAST(JSON_VALUE(coin, '$.total_volume') AS FLOAT64)                 AS volume_24h,
  CAST(JSON_VALUE(coin, '$.price_change_percentage_24h') AS FLOAT64)  AS pct_change_24h,
  snapshot_ts,
  source_file
FROM crypto.stg_coins_markets;
