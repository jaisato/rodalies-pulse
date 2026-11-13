{% macro classify_delay_bucket(delay_col, schedule_rel_col) %}
    case
        when {{ schedule_rel_col }} = 'CANCELED' or {{ delay_col }} >= 900 then 'SEVERE_INCIDENT'
        when {{ delay_col }} >= 600 then 'MAJOR_DELAY'
        when {{ delay_col }} > 180 then 'MINOR_DELAY'
        else 'ON_TIME'
    end
{% endmacro %}

{% macro classify_time_band(ts_col) %}
    case
        when extract('hour' from {{ ts_col }}) between 7 and 9 then 'MORNING_PEAK'
        when extract('hour' from {{ ts_col }}) between 17 and 19 then 'EVENING_PEAK'
        when extract('hour' from {{ ts_col }}) between 10 and 16 then 'MIDDAY'
        else 'OFF_PEAK'
    end
{% endmacro %}
