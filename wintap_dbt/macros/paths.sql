{# Return the general dataset root used for outputs such as the DuckDB database. #}
{% macro dataset_path() -%}
    {{ var('dataset') }}
{%- endmacro %}

{# Return the configured parent for raw_sensor or the default compacted sibling. #}
{% macro raw_sensor_dataset_path() -%}
    {{ var('raw_sensor_dataset').rstrip('/') }}
{%- endmacro %}

{# Return one selected-contract event directory. #}
{% macro raw_sensor_path(event_type) -%}
    {{ selected_event_path(event_type) }}
{%- endmacro %}

{# Direct compacted event root; default is a sibling of raw_sensor. #}
{% macro compacted_root_path() -%}
    {{ return(var('compacted_root', '').rstrip('/') or raw_sensor_dataset_path() ~ '/compacted') }}
{%- endmacro %}

{# One explicit input contract per DBT invocation: raw OR compacted. #}
{% macro input_mode() -%}
    {%- set value = env_var('WINTAP_DBT_INPUT_MODE', '') | lower | trim -%}
    {%- if value not in ['raw', 'compacted'] -%}
        {{ exceptions.raise_compiler_error('WINTAP_DBT_INPUT_MODE must be explicitly set to raw or compacted') }}
    {%- endif -%}
    {{ return(value) }}
{%- endmacro %}

{% macro selected_input_root() -%}
    {%- if input_mode() == 'compacted' -%}
        {%- set compacted = compacted_root_path().rstrip('/') -%}
        {%- set raw_root = raw_sensor_dataset_path().rstrip('/') ~ '/raw_sensor' -%}
        {%- if compacted == raw_root or compacted.startswith(raw_root ~ '/') or raw_root.startswith(compacted ~ '/') -%}
            {{ exceptions.raise_compiler_error('Compacted root must be separate from the raw_sensor root') }}
        {%- endif -%}
        {{ return(compacted_root_path()) }}
    {%- endif -%}
    {{ return(raw_sensor_dataset_path() ~ '/raw_sensor') }}
{%- endmacro %}

{% macro selected_event_path(event_type) -%}
    {{ return(selected_input_root() ~ '/' ~ event_type) }}
{%- endmacro %}

{# Resolve only the selected input root before S3 setup. #}
{% macro active_input_roots() -%}
    {{ return([selected_input_root()]) }}
{%- endmacro %}

{% macro raw_event_input_paths(event_type) -%}
    {{ return([selected_event_path(event_type)]) }}
{%- endmacro %}

{# Build a recursive parquet glob for one selected event type. #}
{% macro raw_sensor_glob(event_type) -%}
    {{ raw_sensor_path(event_type) }}/**/*.parquet
{%- endmacro %}

{# Expand the configured inclusive day window into dayPK strings. #}
{% macro requested_day_pks() -%}
    {%- set start_day = modules.datetime.datetime.strptime(var('start_day') | string, '%Y%m%d') -%}
    {%- set end_day = modules.datetime.datetime.strptime(var('end_day') | string, '%Y%m%d') -%}
    {%- if end_day < start_day -%}
        {{ exceptions.raise_compiler_error('WINTAP_DBT_END_DAY must be greater than or equal to WINTAP_DBT_START_DAY') }}
    {%- endif -%}
    {%- set ns = namespace(current_day=start_day, day_pks=[]) -%}
    {%- for _ in range((end_day - start_day).days + 1) -%}
        {% do ns.day_pks.append(ns.current_day.strftime('%Y%m%d')) %}
        {% set ns.current_day = ns.current_day + modules.datetime.timedelta(days=1) %}
    {%- endfor -%}
    {{ return(ns.day_pks) }}
{%- endmacro %}

{# Normalize an optional hour env var to HH format and enforce 00-23. #}
{% macro normalized_hour(hour_value, default_hour) -%}
    {%- set raw_hour = hour_value | string | trim -%}
    {%- if raw_hour == '' -%}
        {{ return(default_hour) }}
    {%- endif -%}
    {%- if not raw_hour.isdigit() or raw_hour | length > 2 -%}
        {{ exceptions.raise_compiler_error('Hour values must be numeric hours between 00 and 23') }}
    {%- endif -%}
    {%- set hour_int = raw_hour | int -%}
    {%- if hour_int < 0 or hour_int > 23 -%}
        {{ exceptions.raise_compiler_error('Hour values must be between 00 and 23') }}
    {%- endif -%}
    {{ return('%02d' % hour_int) }}
{%- endmacro %}

{# Report whether the build is constrained to an hour-level window. #}
{% macro hour_window_enabled() -%}
    {{ return((var('start_hour') | string | trim) != '' or (var('end_hour') | string | trim) != '') }}
{%- endmacro %}

{% macro compacted_window_validated() -%}
    {%- set value = env_var('WINTAP_DBT_COMPACTED_WINDOW_VALIDATED', '') | lower | trim -%}
    {{ return(value in ['1', 'true', 'yes', 'on']) }}
{%- endmacro %}

{% macro compacted_effective_start_day() -%}
    {{ return(var('compacted_effective_start_day', '') or var('start_day') | string) }}
{%- endmacro %}

{% macro compacted_effective_end_day() -%}
    {%- if execute and input_mode() == 'compacted' -%}
        {%- set rows = run_query("select effective_end_day from main.__wintap_compacted_manifest_state where invocation_id = '" ~ (invocation_id | replace("'", "''")) ~ "'") -%}
        {%- if rows is not none and rows.rows | length == 1 -%}{{ return(rows.rows[0][0]) }}{%- endif -%}
    {%- endif -%}
    {{ return(var('compacted_effective_end_day', '') or env_var('WINTAP_DBT_EFFECTIVE_END_DAY', '') or var('end_day') | string) }}
{%- endmacro %}

{% macro compacted_effective_start_hour() -%}
    {{ return(var('compacted_effective_start_hour', '') or start_hour_pk()) }}
{%- endmacro %}

{% macro compacted_effective_end_hour() -%}
    {%- if execute and input_mode() == 'compacted' -%}
        {%- set rows = run_query("select effective_end_hour from main.__wintap_compacted_manifest_state where invocation_id = '" ~ (invocation_id | replace("'", "''")) ~ "'") -%}
        {%- if rows is not none and rows.rows | length == 1 -%}{{ return(rows.rows[0][0]) }}{%- endif -%}
    {%- endif -%}
    {{ return(var('compacted_effective_end_hour', '') or env_var('WINTAP_DBT_EFFECTIVE_END_HOUR', '') or end_hour_pk()) }}
{%- endmacro %}

{# Return the inclusive lower hour bound for partition filtering. #}
{% macro start_hour_pk() -%}
    {{ return(normalized_hour(var('start_hour'), '00')) }}
{%- endmacro %}

{# Return the inclusive upper hour bound for partition filtering. #}
{% macro end_hour_pk() -%}
    {{ return(normalized_hour(var('end_hour'), '23')) }}
{%- endmacro %}

{# Build partition globs for one physical event directory. #}
{% macro partition_globs_for_path(event_path) -%}
    {%- set ns = namespace(globs=[]) -%}
    {%- if not hour_window_enabled() -%}
        {%- for day_pk in requested_day_pks() -%}
            {% do ns.globs.append(event_path ~ '/dayPK=' ~ day_pk ~ '/**/*.parquet') %}
        {%- endfor -%}
        {{ return(ns.globs) }}
    {%- endif -%}

    {%- set start_day = var('start_day') | string -%}
    {%- set end_day = var('end_day') | string -%}
    {%- set start_hour = start_hour_pk() -%}
    {%- set end_hour = end_hour_pk() -%}
    {%- if (end_day ~ end_hour) < (start_day ~ start_hour) -%}
        {{ exceptions.raise_compiler_error('WINTAP_DBT_END_DAY/WINTAP_DBT_END_HOUR must be greater than or equal to WINTAP_DBT_START_DAY/WINTAP_DBT_START_HOUR') }}
    {%- endif -%}

    {%- for day_pk in requested_day_pks() -%}
        {%- set day_start_hour = start_hour if day_pk == start_day else '00' -%}
        {%- set day_end_hour = end_hour if day_pk == end_day else '23' -%}
        {%- for hour_int in range(day_start_hour | int, (day_end_hour | int) + 1) -%}
            {% do ns.globs.append(event_path ~ '/dayPK=' ~ day_pk ~ '/hourPK=' ~ ('%02d' % hour_int) ~ '/**/*.parquet') %}
        {%- endfor -%}
    {%- endfor -%}
    {{ return(ns.globs) }}
{%- endmacro %}

{# Expand only the selected root; no raw/compacted fallback or mixing. #}
{% macro raw_sensor_partition_globs(event_type) -%}
    {%- set ns = namespace(globs=[]) -%}
    {%- for event_path in raw_event_input_paths(event_type) -%}
        {% do ns.globs.extend(partition_globs_for_path(event_path)) %}
    {%- endfor -%}
    {{ return(ns.globs) }}
{%- endmacro %}

{% macro compacted_window_globs() -%}
    {%- set root = compacted_root_path() -%}
    {%- set catalog = compacted_contract_catalog() -%}
    {%- set ns = namespace(globs=[]) -%}
    {%- for family in catalog['families'].keys() | list -%}
        {%- for day_pk in requested_day_pks() -%}
            {%- set day_start_hour = start_hour_pk() if day_pk == var('start_day') else '00' -%}
            {%- set day_end_hour = end_hour_pk() if day_pk == var('end_day') else '23' -%}
            {%- for hour_int in range(day_start_hour | int, (day_end_hour | int) + 1) -%}
                {% do ns.globs.append(root ~ '/' ~ family ~ '/dayPK=' ~ day_pk ~ '/hourPK=' ~ ('%02d' % hour_int) ~ '/**/*.parquet') %}
            {%- endfor -%}
        {%- endfor -%}
    {%- endfor -%}
    {{ return(ns.globs) }}
{%- endmacro %}

{# Enumerate only selected day/hour partitions, including unknown family roots. #}
{% macro compacted_selected_window_globs() -%}
    {%- set ns = namespace(globs=[]) -%}
    {%- for day_pk in requested_day_pks() -%}
        {%- set day_start_hour = start_hour_pk() if day_pk == var('start_day') else '00' -%}
        {%- set day_end_hour = end_hour_pk() if day_pk == var('end_day') else '23' -%}
        {%- for hour_int in range(day_start_hour | int, (day_end_hour | int) + 1) -%}
            {% do ns.globs.append(compacted_root_path() ~ '/*/dayPK=' ~ day_pk ~ '/hourPK=' ~ ('%02d' % hour_int) ~ '/**/*.parquet') %}
        {%- endfor -%}
    {%- endfor -%}
    {{ return(ns.globs) }}
{%- endmacro %}

{% macro compacted_selected_family_globs(event_type) -%}
    {%- set ns = namespace(globs=[]) -%}
    {%- if event_type not in compacted_contract_catalog()['families'] -%}
        {{ exceptions.raise_compiler_error('Unknown compacted v1 family: ' ~ event_type) }}
    {%- endif -%}
    {%- for day_pk in requested_day_pks() -%}
        {%- set day_start_hour = start_hour_pk() if day_pk == var('start_day') else '00' -%}
        {%- set day_end_hour = end_hour_pk() if day_pk == var('end_day') else '23' -%}
        {%- for hour_int in range(day_start_hour | int, (day_end_hour | int) + 1) -%}
            {% do ns.globs.append(compacted_root_path() ~ '/' ~ event_type ~ '/dayPK=' ~ day_pk ~ '/hourPK=' ~ ('%02d' % hour_int) ~ '/**/*.parquet') %}
        {%- endfor -%}
    {%- endfor -%}
    {{ return(ns.globs) }}
{%- endmacro %}

{% macro all_event_globs(event_type) -%}
    {{ return([selected_event_path(event_type) ~ '/**/*.parquet']) }}
{%- endmacro %}

{# Keep only requested globs that currently contain at least one file. #}
{% macro matching_raw_sensor_partition_globs(event_type) -%}
    {%- if input_mode() == 'compacted' -%}
        {{ return(compacted_family_files(event_type)) }}
    {%- endif -%}
    {%- set requested_globs =
        raw_sensor_partition_globs(event_type)
    -%}
    {%- if not execute -%}
        {{ return(requested_globs) }}
    {%- endif -%}

    {%- set ns = namespace(existing_globs=[]) -%}
    {%- for glob_path in requested_globs -%}
        {%- set sql -%}
            select count(*) as num_files
            from glob('{{ glob_path | replace("'", "''") }}')
        {%- endset -%}
        {%- set results = run_query(sql) -%}
        {%- if results is not none and results|length > 0 and results.columns[0].values()[0] > 0 -%}
            {% do ns.existing_globs.append(glob_path) %}
        {%- endif -%}
    {%- endfor -%}

    {{ return(ns.existing_globs) }}
{%- endmacro %}

{% macro compacted_family_partition_globs(event_type) -%}
    {%- set root = selected_event_path(event_type) -%}
    {%- set ns = namespace(globs=[]) -%}
    {%- for day_pk in compacted_effective_day_pks() -%}
        {%- set day_start_hour = compacted_effective_start_hour() if day_pk == compacted_effective_start_day() else '00' -%}
        {%- set day_end_hour = compacted_effective_end_hour() if day_pk == compacted_effective_end_day() else '23' -%}
        {%- for hour_int in range(day_start_hour | int, (day_end_hour | int) + 1) -%}
            {% do ns.globs.append(root ~ '/dayPK=' ~ day_pk ~ '/hourPK=' ~ ('%02d' % hour_int) ~ '/**/*.parquet') %}
        {%- endfor -%}
    {%- endfor -%}
    {{ return(ns.globs) }}
{%- endmacro %}

{% macro compacted_effective_day_pks() -%}
    {%- set start_value = compacted_effective_start_day() -%}
    {%- set end_value = compacted_effective_end_day() -%}
    {%- set start_dt = modules.datetime.datetime.strptime(start_value, '%Y%m%d') -%}
    {%- set end_dt = modules.datetime.datetime.strptime(end_value, '%Y%m%d') -%}
    {%- set ns = namespace(days=[]) -%}
    {%- for _ in range((end_dt - start_dt).days + 1) -%}
        {% do ns.days.append((start_dt + modules.datetime.timedelta(days=loop.index0)).strftime('%Y%m%d')) %}
    {%- endfor -%}
    {{ return(ns.days) }}
{%- endmacro %}

{% macro compacted_family_files(event_type) -%}
    {%- if not execute -%}
        {{ return([]) }}
    {%- endif -%}
    {%- set family = compacted_family_name(event_type) -%}
    {%- set escaped_id = invocation_id | replace("'", "''") -%}
    {%- set escaped_family = family | replace("'", "''") -%}
    {%- set rows = run_query("select path from main.__wintap_compacted_manifest_files where invocation_id = '" ~ escaped_id ~ "' and family = '" ~ escaped_family ~ "' order by path") -%}
    {%- set ns = namespace(paths=[]) -%}
    {%- if rows is not none -%}
        {%- for row in rows.rows -%}{% do ns.paths.append(row[0]) %}{%- endfor -%}
    {%- endif -%}
    {{ return(ns.paths) }}
{%- endmacro %}

{# Prefer existing globs at runtime, but fall back to requested globs for compilation. #}
{% macro raw_sensor_partition_globs_for_scan(event_type) -%}
    {%- if input_mode() == 'compacted' -%}
        {{ return(compacted_family_files(event_type)) }}
    {%- endif -%}
    {%- set matching_globs = matching_raw_sensor_partition_globs(event_type) -%}
    {%- if matching_globs | length > 0 -%}
        {{ return(matching_globs) }}
    {%- endif -%}
    {{ return(raw_sensor_partition_globs(event_type)) }}
{%- endmacro %}

{# Render one or more globs as SQL for DuckDB parquet_scan/glob calls. #}
{% macro raw_globs_sql(globs) -%}
    {%- if globs | length == 1 -%}
        '{{ globs[0] | replace("'", "''") }}'
    {%- else -%}
        [
        {%- for glob_path in globs -%}
            '{{ glob_path | replace("'", "''") }}'{% if not loop.last %}, {% endif %}
        {%- endfor -%}
        ]
    {%- endif -%}
{%- endmacro %}

{# Render the final SQL glob expression used to scan one raw event type. #}
{% macro raw_sensor_partition_globs_sql(event_type) -%}
    {{ raw_globs_sql(raw_sensor_partition_globs_for_scan(event_type)) }}
{%- endmacro %}

{# Build a day-only partition predicate for already-scanned selected rows. #}
{% macro day_filter(alias='') -%}
    {%- set prefix = alias ~ '.' if alias else '' -%}
    cast({{ prefix }}dayPK as bigint) between {{ var('start_day') }} and {{ var('end_day') }}
{%- endmacro %}

{# Build the inclusive day/hour predicate used after parquet_scan. #}
{% macro partition_filter(alias='') -%}
    {%- set compacted = input_mode() == 'compacted' -%}
    {%- set start_day = compacted_effective_start_day() if compacted else var('start_day') | string -%}
    {%- set end_day = compacted_effective_end_day() if compacted else var('end_day') | string -%}
    {%- set start_hour = compacted_effective_start_hour() if compacted else start_hour_pk() -%}
    {%- set end_hour = compacted_effective_end_hour() if compacted else end_hour_pk() -%}
    {%- if not hour_window_enabled() -%}
        {%- set prefix = alias ~ '.' if alias else '' -%}
        cast({{ prefix }}dayPK as bigint) between {{ start_day }} and {{ end_day }}
    {%- else -%}
        {%- set prefix = alias ~ '.' if alias else '' -%}
        (cast({{ prefix }}dayPK as bigint) * 100 + cast({{ prefix }}hourPK as bigint)) between {{ (start_day | int) * 100 + (start_hour | int) }} and {{ (end_day | int) * 100 + (end_hour | int) }}
    {%- endif -%}
{%- endmacro %}
