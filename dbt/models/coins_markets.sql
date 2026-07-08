-- Transformación (la "T" del ELT): de staging cruda a tabla analítica tipada.
--
-- JSON_VALUE devuelve siempre STRING (o NULL si la ruta no existe);
-- los CAST son los que fijan el tipo analítico de cada columna.

select
  json_value(coin, '$.id')                                            as coin_id,
  json_value(coin, '$.symbol')                                        as symbol,
  json_value(coin, '$.name')                                          as name,
  cast(json_value(coin, '$.current_price') as float64)                as usd_price,
  cast(json_value(coin, '$.market_cap') as float64)                   as market_cap,
  cast(json_value(coin, '$.market_cap_rank') as int64)                as market_cap_rank,
  cast(json_value(coin, '$.total_volume') as float64)                 as volume_24h,
  cast(json_value(coin, '$.price_change_percentage_24h') as float64)  as pct_change_24h,
  snapshot_ts,
  source_file
from {{ source('crypto', 'stg_coins_markets') }}
