-- A city that silently drops out would leave a stale tile on the dashboard.
select c.city_id
from {{ ref('cities') }} as c
where not exists (
    select 1
    from {{ ref('fct_city_day') }} as f
    where f.city_id = c.city_id
        and f.local_date >= (select max(local_date) from {{ ref('fct_city_day') }}) - 7
)
