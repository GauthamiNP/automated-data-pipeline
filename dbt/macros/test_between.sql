{#- Rows outside [low, high]. Nulls pass, so pair with not_null where that matters. -#}
{% test between(model, column_name, low, high) %}
select * from {{ model }}
where {{ column_name }} < {{ low }} or {{ column_name }} > {{ high }}
{% endtest %}
