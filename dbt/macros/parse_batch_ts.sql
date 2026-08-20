{#-
    Parse a GDELT batch timestamp string (YYYYMMDDHHMMSS) into a UTC-naive timestamp.

    DuckDB: strptime, %M = minutes.
    Trino/Athena: date_parse, %i = minutes (%M is a FULL month name there - a silent
    corruption trap, which is exactly why this macro exists).
-#}
{% macro parse_batch_ts(column) %}
    {% if target.type == "duckdb" %}
        strptime({{ column }}, '%Y%m%d%H%M%S')
    {% elif target.type in ("athena", "trino") %}
        date_parse({{ column }}, '%Y%m%d%H%i%s')
    {% else %}
        {% do exceptions.raise_compiler_error("parse_batch_ts: unsupported target type " ~ target.type) %}
    {% endif %}
{% endmacro %}
