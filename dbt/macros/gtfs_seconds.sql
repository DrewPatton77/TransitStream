{% macro gtfs_seconds(col) %}
    case
        when trim({{ col }}) rlike '^[0-9]{1,3}:[0-9]{2}:[0-9]{2}$'
        then cast(split(trim({{ col }}), ':')[0] as int) * 3600
           + cast(split(trim({{ col }}), ':')[1] as int) * 60
           + cast(split(trim({{ col }}), ':')[2] as int)
    end
{% endmacro %}