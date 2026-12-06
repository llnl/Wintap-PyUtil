{# Probe the actual engine/settings used by the build, without scanning all data. #}
{% macro validate_raw_sensor_source() -%}
    {%- if not execute -%}
        {{ return('') }}
    {%- endif -%}
    {% do configure_raw_sensor_access() %}
    {% if input_mode() == 'compacted' %}
        {% do validate_compacted_footer_contract() %}
        {{ return('') }}
    {% endif %}
    {%- set source = selected_input_root() -%}
    {% do log('Checking raw source: ' ~ source ~ ' window ' ~ var('start_day') ~ '/' ~ start_hour_pk() ~ ' through ' ~ var('end_day') ~ '/' ~ end_hour_pk(), info=true) %}
    {%- set ns = namespace(sample=none) -%}
    {# Raw-only access probe: compacted preflight above checks all selected files. #}
    {%- set catalog = compacted_contract_catalog() -%}
    {%- set events = catalog['families'].keys() | list -%}
    {%- for event_type in events -%}
        {%- if ns.sample is none -%}
            {%- for glob_path in raw_sensor_partition_globs(event_type) -%}
                {%- if ns.sample is none -%}
                    {%- set escaped_glob = glob_path | replace("'", "''") -%}
                    {%- set files = run_query("select file from glob('" ~ escaped_glob ~ "') limit 1") -%}
                    {%- if files is not none and files | length > 0 -%}
                        {% set ns.sample = files.columns[0].values()[0] %}
                    {%- endif -%}
                {%- endif -%}
            {%- endfor -%}
        {%- endif -%}
    {%- endfor -%}
    {%- if ns.sample is none -%}
        {% do log('No supported Parquet files found in the selected input window at ' ~ source ~ '; event models use typed empty relations.', info=true) %}
        {{ return('') }}
    {%- endif -%}
    {% do log('Checking Parquet read access: ' ~ ns.sample, info=true) %}
    {%- set escaped_sample = ns.sample | replace("'", "''") -%}
    {% do run_query("describe select * from parquet_scan('" ~ escaped_sample ~ "', hive_partitioning=false)") %}
    {% do log('Raw source check passed (listing and one Parquet schema; full validation occurs during build).', info=true) %}
    {{ return('') }}
{%- endmacro %}

{% macro validate_compacted_footer_contract() -%}
    {%- if not execute -%}{{ return('') }}{%- endif -%}
    {%- if input_mode() != 'compacted' -%}{{ return('') }}{%- endif -%}
    {%- if not compacted_window_validated() -%}
        {{ exceptions.raise_compiler_error('Set WINTAP_DBT_COMPACTED_WINDOW_VALIDATED=true only after validating completeness of the operator-selected compacted window') }}
    {%- endif -%}
    {%- set catalog = compacted_contract_catalog() -%}
    {%- for glob_path in compacted_selected_window_globs() -%}
        {%- set escaped_glob = glob_path | replace("'", "''") -%}
        {%- set selected_files = run_query("select file from glob('" ~ escaped_glob ~ "')") -%}
        {%- if selected_files is not none -%}
            {%- for row in selected_files.rows -%}
                {%- set selected_path = row[0] | string -%}
                {%- set relative_path = selected_path | replace(compacted_root_path() ~ '/', '', 1) -%}
                {%- set selected_family = relative_path.split('/')[0] -%}
                {%- if selected_family not in catalog['families'] -%}
                    {{ exceptions.raise_compiler_error('Unsupported compacted v1 family or historical alias in selected window: ' ~ selected_family) }}
                {%- endif -%}
            {%- endfor -%}
        {%- endif -%}
    {%- endfor -%}
    {%- for family in catalog['families'].keys() | list -%}
        {%- for glob_path in compacted_selected_family_globs(family) -%}
            {%- set escaped_glob = glob_path | replace("'", "''") -%}
            {%- set files = run_query("select file from glob('" ~ escaped_glob ~ "')") -%}
            {%- if files is not none -%}
                {%- for row in files.rows -%}
                    {%- set file_path = row[0] | string | replace("'", "''") -%}
                    {%- set metadata = run_query("select cast(key as varchar), cast(value as varchar) from parquet_kv_metadata('" ~ file_path ~ "')") -%}
                    {%- set values = namespace(contract_id='', contract_digest='') -%}
                    {%- for item in metadata.rows -%}
                        {%- if item[0] == 'contract_id' -%}{%- set values.contract_id = item[1] -%}{%- endif -%}
                        {%- if item[0] == 'contract_digest' -%}{%- set values.contract_digest = item[1] -%}{%- endif -%}
                    {%- endfor -%}
                    {%- if values.contract_id != catalog['contract_id'] or values.contract_digest != catalog['digest'] -%}
                        {{ exceptions.raise_compiler_error('Compacted input file does not match generated fixed v1 catalog: ' ~ file_path) }}
                    {%- endif -%}
                    {%- set expected_fields = catalog['families'][family] -%}
                    {%- set described = run_query("describe select * from parquet_scan('" ~ file_path ~ "', hive_partitioning=false, union_by_name=false)") -%}
                    {%- if described.rows | length != expected_fields | length -%}
                        {{ exceptions.raise_compiler_error('Compacted input schema differs from generated v1 catalog: ' ~ file_path) }}
                    {%- endif -%}
                    {%- for index in range(expected_fields | length) -%}
                        {%- if described.rows[index][0] != expected_fields[index]['name'] or described.rows[index][1] | upper != expected_fields[index]['type'] -%}
                            {{ exceptions.raise_compiler_error('Compacted input schema differs from generated v1 catalog: ' ~ file_path) }}
                        {%- endif -%}
                    {%- endfor -%}
                {%- endfor -%}
            {%- endif -%}
        {%- endfor -%}
    {%- endfor -%}
    {{ return('') }}
{%- endmacro %}
