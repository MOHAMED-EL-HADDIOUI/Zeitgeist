{#-
    Extract the first match group from a string.

    DuckDB uses regexp_extract(string, pattern, group); Trino uses
    regexp_extract(string, pattern) returning group 0 (whole match).
-#}
{% macro regexp_extract_first(column, pattern) %}
    {% if target.type == "duckdb" %}
        regexp_extract({{ column }}, '{{ pattern }}', 1)
    {% elif target.type in ("athena", "trino") %}
        regexp_extract({{ column }}, '{{ pattern }}')
    {% else %}
        {% do exceptions.raise_compiler_error("regexp_extract_first: unsupported target type " ~ target.type) %}
    {% endif %}
{% endmacro %}
