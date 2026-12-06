{# Return the selected fixed-contract event directory. #}
{% macro raw_event_path(event_type) -%}
    {{ selected_event_path(event_type) }}
{%- endmacro %}

{# Report whether the requested raw event has any files in the selected window. #}
{% macro raw_event_exists(event_type) -%}
    {%- if not execute -%}
        {{ return(true) }}
    {%- endif -%}
    {%- if input_mode() == 'compacted' -%}
        {%- set event_type = compacted_family_name(event_type) -%}
    {%- endif -%}
    {{ return(matching_raw_sensor_partition_globs(event_type) | length > 0) }}
{%- endmacro %}

{% macro compacted_family_name(event_type) -%}
    {%- set catalog = compacted_contract_catalog() -%}
    {%- if event_type not in catalog['families'] -%}
        {{ exceptions.raise_compiler_error('Unsupported compacted v1 family or alias: ' ~ event_type) }}
    {%- endif -%}
    {{ return(event_type) }}
{%- endmacro %}

{# Return the first alias that resolves to existing raw parquet. #}
{% macro first_existing_raw_event(event_types) -%}
    {%- if input_mode() == 'compacted' -%}
        {%- set family = compacted_family_name(event_types[0]) -%}
        {%- if raw_event_exists(family) -%}{{ return(family) }}{%- endif -%}
        {{ return(none) }}
    {%- endif -%}
    {%- for event_type in event_types -%}
        {%- if raw_event_exists(event_type) -%}
            {{ return(event_type) }}
        {%- endif -%}
    {%- endfor -%}
    {{ return(none) }}
{%- endmacro %}

{# Scan the first available raw event from a list of historical aliases. #}
{% macro raw_scan_for(event_types) -%}
    {%- if input_mode() == 'compacted' -%}
        {%- set family = compacted_family_name(event_types[0]) -%}
        {{ parquet_relation(family) }}
    {%- else -%}
    {%- set event_type = first_existing_raw_event(event_types) -%}
    {%- if event_type is none -%}
        {%- set ns = namespace(event_type=none) -%}
        {%- if execute -%}
            {%- for candidate in event_types -%}
                {%- set probe = run_query('select file from glob(' ~ raw_globs_sql(all_event_globs(candidate)) ~ ') limit 1') -%}
                {%- if ns.event_type is none and probe is not none and probe | length > 0 -%}
                    {%- set ns.event_type = candidate -%}
                {%- endif -%}
            {%- endfor -%}
        {%- endif -%}
        {%- if ns.event_type is none -%}
            {{ exceptions.raise_compiler_error('No selected-root parquet schema found for aliases: ' ~ event_types | join(', ')) }}
        {%- endif -%}
        (select * from parquet_scan(
            {{ raw_globs_sql(all_event_globs(ns.event_type)) }},
            hive_partitioning={{ 'false' if input_mode() == 'compacted' else '1' }},
            union_by_name={{ 'false' if input_mode() == 'compacted' else 'true' }}
        ) where false)
    {%- else -%}
        {{ parquet_relation(event_type) }}
    {%- endif -%}
    {%- endif -%}
{%- endmacro %}

{# Return the columns from the first available raw event alias. #}
{% macro raw_columns(event_types) -%}
    {%- if input_mode() == 'compacted' -%}
        {%- set family = compacted_family_name(event_types[0]) -%}
        {%- set catalog = compacted_contract_catalog() -%}
        {%- set fields = catalog['families'][family] -%}
        {%- set columns = [] -%}
        {%- for field in fields -%}
            {% do columns.append(field['name'] | lower) %}
        {%- endfor -%}
        {{ return(columns) }}
    {%- endif -%}
    {%- if not execute -%}
        {{ return([]) }}
    {%- endif -%}
    {%- set ns = namespace(event_type=none, globs=[]) -%}
    {%- for candidate in event_types -%}
        {%- if ns.event_type is none -%}
            {%- set candidate_globs = matching_raw_sensor_partition_globs(candidate) -%}
            {%- if candidate_globs | length > 0 -%}
                {%- set ns.event_type = candidate -%}
                {%- set ns.globs = candidate_globs -%}
            {%- endif -%}
        {%- endif -%}
    {%- endfor -%}
    {%- if ns.event_type is none -%}
        {%- for candidate in event_types -%}
            {%- set probe = run_query('select file from glob(' ~ raw_globs_sql(all_event_globs(candidate)) ~ ') limit 1') -%}
            {%- if ns.event_type is none and probe is not none and probe | length > 0 -%}
                {%- set ns.event_type = candidate -%}
                {%- set ns.globs = all_event_globs(candidate) -%}
            {%- endif -%}
        {%- endfor -%}
    {%- endif -%}
    {%- if ns.event_type is none -%}
        {{ return([]) }}
    {%- endif -%}
    {%- set description = run_query(
        'describe select * from parquet_scan(' ~ raw_globs_sql(ns.globs) ~ ', hive_partitioning=' ~ ('false' if input_mode() == 'compacted' else '1') ~ ', union_by_name=' ~ ('false' if input_mode() == 'compacted' else 'true') ~ ')'
    ) -%}
    {%- set columns = [] -%}
    {%- for row in description.rows -%}
        {% do columns.append(row[0] | lower) %}
    {%- endfor -%}
    {{ return(columns) }}
{%- endmacro %}

{# Probe whether a column exists in the first available raw event alias. #}
{% macro raw_column_exists(event_types, column_name) -%}
    {%- if not execute -%}
        {{ return(true) }}
    {%- endif -%}
    {{ return(column_name | lower in raw_columns(event_types)) }}
{%- endmacro %}
