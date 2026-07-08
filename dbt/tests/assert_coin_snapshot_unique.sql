-- Test singular: una moneda no puede aparecer dos veces en el mismo
-- snapshot. Si esto devuelve filas, la carga duplicó datos (la
-- idempotencia de load.py falló) y el test rompe el build.

select
  coin_id,
  snapshot_ts,
  count(*) as n
from {{ ref('coins_markets') }}
group by coin_id, snapshot_ts
having count(*) > 1
