{#-
    Extract a JSON array element as a string, NULL-safe.

    DuckDB 1.4+ has -> / ->> operators (extract / extract text).
    Trino/Athena: json_array_get + nullif('', ...) to normalize empty to NULL.
-#}
{% macro json_get_element(column, index) %}
    {% if target.type == "duckdb" %}
        ({{ column }} ->> {{ index }})
    {% elif target.type in ("athena", "trino") %}
        nullif(json_array_get(cast({{ column }} as varchar), {{ index }}), '')
    {% else %}
        {% do exceptions.raise_compiler_error("json_get_element: unsupported target type " ~ target.type) %}
    {% endif %}
{% endmacro %}
