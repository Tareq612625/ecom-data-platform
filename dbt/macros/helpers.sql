{#- Current rows of a silver table: highest version per key. ClickHouse wants FINAL after the alias. -#}
{% macro current(table_name, alias=none) -%}
    {{ source('silver', table_name) }}{% if alias %} as {{ alias }}{% endif %} final
{%- endmacro %}

{#- Dhaka calendar day key (yyyymmdd) of a UTC timestamp. -#}
{% macro dhaka_date_key(column) -%}
    toYYYYMMDD(toTimeZone({{ column }}, '{{ var("business_tz") }}'))
{%- endmacro %}

{#- Dhaka calendar date of a UTC timestamp. -#}
{% macro dhaka_date(column) -%}
    toDate(toTimeZone({{ column }}, '{{ var("business_tz") }}'))
{%- endmacro %}

{#- Open-ended interval bounds for SCD2 dimensions (DateTime64 covers 1900–2299). -#}
{% macro beginning_of_time() -%}toDateTime64('1970-01-01 00:00:00', 3){%- endmacro %}
{% macro end_of_time() -%}toDateTime64('2299-12-31 00:00:00', 3){%- endmacro %}
