select s.station_id, s.station, s.city_id, c.city, c.state
from {{ ref('stations') }} as s
inner join {{ ref('cities') }} as c using (city_id)
