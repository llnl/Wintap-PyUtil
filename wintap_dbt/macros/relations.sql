{# Scan one event type using exactly one selected contract and physical schema. #}
{% macro parquet_relation(event_type) -%}
    {%- if execute and matching_raw_sensor_partition_globs(event_type) | length == 0 -%}
        {%- if input_mode() == 'compacted' -%}
            {{ compacted_empty_relation(event_type) }}
        {%- else -%}
            {%- set all_files = all_event_globs(event_type) -%}
            (select * from parquet_scan({{ raw_globs_sql(all_files) }}, hive_partitioning=1, union_by_name=true) where false)
        {%- endif -%}
    {%- else -%}
    {%- if input_mode() == 'compacted' -%}
        parquet_scan({{ raw_sensor_partition_globs_sql(event_type) }}, hive_partitioning=false, union_by_name=false)
    {%- else -%}
        parquet_scan({{ raw_sensor_partition_globs_sql(event_type) }}, hive_partitioning=1, union_by_name=true)
    {%- endif -%}
    {%- endif -%}
{%- endmacro %}

{% macro compacted_empty_relation(event_type) -%}
    {%- set catalog = compacted_contract_catalog() -%}
    {%- if event_type not in catalog['families'] -%}
        {{ exceptions.raise_compiler_error('Unknown compacted v1 event family: ' ~ event_type) }}
    {%- endif -%}
    {%- set fields = catalog['families'][event_type] -%}
    (select
        {%- for field in fields %}
        cast(null as {{ field['type'] }}) as "{{ field['name'] }}"{% if not loop.last %},{% endif %}
        {%- endfor %}
     where false)
{%- endmacro %}

{# Return a real raw scan when the event directory exists, else a typed empty select. #}
{% macro optional_empty_raw_model(event_type, empty_select_sql) -%}
    {%- set exists = raw_event_exists(event_type) -%}
    {%- if exists -%}
        select *
        from {{ parquet_relation(event_type) }}
        where {{ partition_filter() }}
        group by all
    {%- else -%}
        {{ empty_select_sql }}
    {%- endif -%}
{%- endmacro %}
