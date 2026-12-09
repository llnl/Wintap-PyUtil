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

{% macro resolve_compacted_manifest_window() -%}
    {%- if not execute or input_mode() != 'compacted' -%}{{ return('') }}{%- endif -%}
    {%- if not compacted_window_validated() -%}
        {{ exceptions.raise_compiler_error('Set WINTAP_DBT_COMPACTED_WINDOW_VALIDATED=true only after validating completeness of the operator-selected compacted window') }}
    {%- endif -%}
    {%- set catalog = compacted_contract_catalog() -%}
    {%- set root = compacted_root_path().rstrip('/') -%}
    {%- set start_day = var('start_day') | string -%}
    {%- set end_day = var('end_day') | string -%}
    {%- set start_hour = start_hour_pk() -%}
    {%- set end_hour = end_hour_pk() -%}
    {%- set start_dt = modules.datetime.datetime.strptime(start_day ~ start_hour, '%Y%m%d%H') -%}
    {%- set end_dt = modules.datetime.datetime.strptime(end_day ~ end_hour, '%Y%m%d%H') -%}
    {%- if end_dt < start_dt -%}
        {{ exceptions.raise_compiler_error('Requested compacted range end precedes start') }}
    {%- endif -%}
    {%- set requested = (end_dt - start_dt).total_seconds() // 3600 + 1 -%}
    {%- if requested > 336 -%}
        {{ exceptions.raise_compiler_error('Manifest-backed DBT ranges are limited to 14 days (336 hours)') }}
    {%- endif -%}
    {% do run_query("create table if not exists main.__wintap_compacted_manifest_files (invocation_id varchar, family varchar, path varchar)") %}
    {% do run_query("create table if not exists main.__wintap_compacted_manifest_state (invocation_id varchar, effective_end_day varchar, effective_end_hour varchar, manifest_count integer)") %}
    {%- set existing_state = run_query("select count(*) from main.__wintap_compacted_manifest_state where invocation_id = '" ~ (invocation_id | replace("'", "''")) ~ "'") -%}
    {%- if existing_state.rows[0][0] > 0 -%}
        {%- set previous = run_query("select effective_end_day, effective_end_hour, manifest_count from main.__wintap_compacted_manifest_state where invocation_id = '" ~ (invocation_id | replace("'", "''")) ~ "'") -%}
        {% do log('Compacted manifest range requested=' ~ var('start_day') ~ '/' ~ start_hour_pk() ~ '..' ~ var('end_day') ~ '/' ~ end_hour_pk() ~ ' effective=' ~ var('start_day') ~ '/' ~ start_hour_pk() ~ '..' ~ previous.rows[0][0] ~ '/' ~ previous.rows[0][1] ~ ' status=' ~ ('truncated_tail' if previous.rows[0][0] != var('end_day') or previous.rows[0][1] != end_hour_pk() else 'complete') ~ ' manifests=' ~ previous.rows[0][2], info=true) %}
        {{ return('') }}
    {%- endif -%}
    {% do run_query("delete from main.__wintap_compacted_manifest_files where invocation_id = '" ~ (invocation_id | replace("'", "''")) ~ "'") %}
    {%- set ns = namespace(files_inserted=0, latest=none, gap=none, digests=[]) -%}
    {%- for _ in range(requested | int) -%}
        {%- set hour_dt = start_dt + modules.datetime.timedelta(hours=loop.index0) -%}
        {%- set day_pk = hour_dt.strftime('%Y%m%d') -%}
        {%- set hour_pk = hour_dt.strftime('%H') -%}
        {%- set manifest_path = root ~ '/_manifests/dayPK=' ~ day_pk ~ '/hourPK=' ~ hour_pk ~ '.json' -%}
        {%- set escaped_manifest = manifest_path | replace("'", "''") -%}
        {%- set manifest_presence = run_query("select file from glob('" ~ escaped_manifest ~ "')") -%}
        {%- if manifest_presence is none or manifest_presence.rows | length == 0 -%}
            {%- set ns.gap = hour_dt -%}
            {%- break -%}
        {%- endif -%}
        {%- set manifest_text_rows = run_query("select content from read_text('" ~ escaped_manifest ~ "')") -%}
        {%- if manifest_text_rows.rows | length != 1 -%}
            {{ exceptions.raise_compiler_error('Manifest is missing or ambiguous for ' ~ day_pk ~ '/' ~ hour_pk) }}
        {%- endif -%}
        {%- set content = manifest_text_rows.rows[0][0] -%}
        {%- if content | length == 0 or not content.lstrip().startswith('{') -%}
            {{ exceptions.raise_compiler_error('Manifest is not a JSON object for ' ~ day_pk ~ '/' ~ hour_pk) }}
        {%- endif -%}
        {%- if content | length > 4194304 -%}
            {{ exceptions.raise_compiler_error('Manifest exceeds maximum size for ' ~ day_pk ~ '/' ~ hour_pk) }}
        {%- endif -%}
        {%- set escaped_content = content | replace("'", "''") -%}
        {%- set decoded = run_query("select json_extract_string(content, '$.manifest_digest'), json_extract_string(content, '$.contract_id'), json_extract_string(content, '$.contract_digest'), json_extract_string(content, '$.dayPK'), json_extract_string(content, '$.hourPK'), try_cast(json_extract(content, '$.manifest_version') as integer), json_extract(content, '$.families'), json_extract_string(content, '$.run_id'), json_extract_string(content, '$.source_inventory_digest') from read_text('" ~ escaped_manifest ~ "')") -%}
        {%- if decoded is none or decoded.rows | length != 1 -%}
            {{ exceptions.raise_compiler_error('Malformed manifest for ' ~ day_pk ~ '/' ~ hour_pk) }}
        {%- endif -%}
        {%- set row = decoded.rows[0] -%}
        {%- if row[1] != catalog['contract_id'] or row[2] != catalog['digest'] or row[3] != day_pk or row[4] != hour_pk or row[5] != 1 -%}
            {{ exceptions.raise_compiler_error('Manifest identity or contract mismatch for ' ~ day_pk ~ '/' ~ hour_pk) }}
        {%- endif -%}
        {%- set identity_check = run_query("select regexp_full_match('" ~ (row[8] | string | replace("'", "''")) ~ "', '[0-9a-fA-F]{64}')") -%}
        {%- if row[7] is none or row[7] | length == 0 or row[7] | length > 128 or row[8] is none or row[8] != row[8] | lower or not identity_check.rows[0][0] -%}
            {{ exceptions.raise_compiler_error('Manifest run/source identity is malformed for ' ~ day_pk ~ '/' ~ hour_pk) }}
        {%- endif -%}
        {%- set digest_check = run_query("select regexp_full_match('" ~ (row[0] | string | replace("'", "''")) ~ "', '[0-9a-f]{64}')") -%}
        {%- if not digest_check.rows[0][0] -%}
            {{ exceptions.raise_compiler_error('Manifest digest format is invalid for ' ~ day_pk ~ '/' ~ hour_pk) }}
        {%- endif -%}
        {%- set unsigned = content | replace('"manifest_digest":"' ~ row[0] ~ '"', '"manifest_digest":"' ~ ('0' * 64) ~ '"') -%}
        {%- set unsigned_sql = unsigned | replace("'", "''") -%}
        {%- set calculated = run_query("select sha256('" ~ unsigned_sql ~ "')") -%}
        {%- if calculated.rows[0][0] != row[0] -%}
            {{ exceptions.raise_compiler_error('Manifest digest mismatch for ' ~ day_pk ~ '/' ~ hour_pk) }}
        {%- endif -%}
        {% do ns.digests.append(day_pk ~ '/' ~ hour_pk ~ ':' ~ row[0][:12]) %}
        {%- set actual_families = run_query("select key from json_each((select json_extract(content, '$.families') from read_text('" ~ escaped_manifest ~ "'))) order by key") -%}
        {%- set actual_family_names = namespace(names=[]) -%}
        {%- for family_row in actual_families.rows -%}{% do actual_family_names.names.append(family_row[0]) %}{%- endfor -%}
        {%- if actual_family_names.names | sort != catalog['families'].keys() | list | sort -%}
            {{ exceptions.raise_compiler_error('Manifest does not explicitly cover all families for ' ~ day_pk ~ '/' ~ hour_pk) }}
        {%- endif -%}
        {%- for family in catalog['families'].keys() | list -%}
            {%- set family_json = "$.families." ~ family -%}
            {%- set family_check = run_query("select json_extract_string(content, '" ~ family_json ~ ".status'), json_extract(content, '" ~ family_json ~ ".files') from read_text('" ~ escaped_manifest ~ "')") -%}
            {%- if family_check.rows | length != 1 or family_check.rows[0][0] not in ['merged', 'empty'] -%}
                {{ exceptions.raise_compiler_error('Manifest family has no terminal outcome: ' ~ family ~ ' at ' ~ day_pk ~ '/' ~ hour_pk) }}
            {%- endif -%}
            {%- set families_json = row[6] | string -%}
            {%- set family_value = run_query("select count(*) from json_each('" ~ (families_json | replace("'", "''")) ~ "') where key = '" ~ family ~ "'") -%}
            {%- if family_value.rows[0][0] != 1 -%}
                {{ exceptions.raise_compiler_error('Manifest family is missing: ' ~ family ~ ' at ' ~ day_pk ~ '/' ~ hour_pk) }}
            {%- endif -%}
            {%- set shard_text = family_check.rows[0][1] | string -%}
            {%- if family_check.rows[0][0] == 'empty' and shard_text != '[]' -%}
                {{ exceptions.raise_compiler_error('Empty manifest family has shards: ' ~ family ~ ' at ' ~ day_pk ~ '/' ~ hour_pk) }}
            {%- elif family_check.rows[0][0] == 'merged' and shard_text in ['[]', 'None', 'null'] -%}
                {{ exceptions.raise_compiler_error('Merged manifest family has no shards: ' ~ family ~ ' at ' ~ day_pk ~ '/' ~ hour_pk) }}
            {%- endif -%}
            {%- set inventory_check = run_query("select count(*), count(distinct json_extract_string(value, '$.key')), sum(case when json_type(value) != 'OBJECT' or json_array_length(json_keys(value)) != 1 or json_type(value, '$.key') != 'VARCHAR' then 1 else 0 end) from read_text('" ~ escaped_manifest ~ "') cross join json_each(json_extract(content, '" ~ family_json ~ ".files'))") -%}
            {%- if inventory_check.rows[0][0] > 100000 or inventory_check.rows[0][0] != inventory_check.rows[0][1] or (inventory_check.rows[0][2] or 0) > 0 -%}
                {{ exceptions.raise_compiler_error('Manifest shard inventory is duplicated or malformed: ' ~ family ~ ' at ' ~ day_pk ~ '/' ~ hour_pk) }}
            {%- endif -%}
            {%- set summary_check = run_query("select count(*) filter (where counts.value is null or counts.value < 0) from read_text('" ~ escaped_manifest ~ "') as manifest cross join unnest([try_cast(json_extract(manifest.content, '" ~ family_json ~ ".source_files') as bigint), try_cast(json_extract(manifest.content, '" ~ family_json ~ ".source_bytes') as bigint), try_cast(json_extract(manifest.content, '" ~ family_json ~ ".source_rows') as bigint), try_cast(json_extract(manifest.content, '" ~ family_json ~ ".output_rows') as bigint)]) as counts(value)") -%}
            {%- if summary_check.rows[0][0] > 0 -%}
                {{ exceptions.raise_compiler_error('Manifest family summary counts are malformed: ' ~ family ~ ' at ' ~ day_pk ~ '/' ~ hour_pk) }}
            {%- endif -%}
        {%- set shards = run_query("select json_extract_string(value, '$.key') from read_text('" ~ escaped_manifest ~ "') cross join json_each(json_extract(content, '" ~ family_json ~ ".files'))") -%}
            {%- if shards is not none -%}
                {%- for shard in shards.rows -%}
                    {%- set key = shard[0] | string -%}
                    {%- if not key.startswith(family ~ '/dayPK=' ~ day_pk ~ '/hourPK=' ~ hour_pk ~ '/') or not key.lower().endswith('.parquet') or '..' in key.split('/') or '' in key.split('/') or '.' in key.split('/') or '\\' in key or '%' in key or '?' in key or '#' in key or '*' in key or '[' in key or ']' in key -%}
                        {{ exceptions.raise_compiler_error('Manifest contains an unsafe shard path for ' ~ family ~ ' at ' ~ day_pk ~ '/' ~ hour_pk) }}
                    {%- endif -%}
                    {%- set full_path = root ~ '/' ~ key -%}
                    {%- set escaped_path = full_path | replace("'", "''") -%}
                    {%- if run_query("select count(*) from glob('" ~ escaped_path ~ "')").rows[0][0] != 1 -%}
                        {{ exceptions.raise_compiler_error('Manifest-listed shard is missing: ' ~ full_path) }}
                    {%- endif -%}
                    {%- set contract_metadata = run_query("select cast(key as varchar), cast(value as varchar) from parquet_kv_metadata('" ~ escaped_path ~ "')") -%}
                    {%- set contract_values = namespace(contract_id='', contract_digest='') -%}
                    {%- for metadata_row in contract_metadata.rows -%}
                        {%- if metadata_row[0] == 'contract_id' -%}{%- set contract_values.contract_id = metadata_row[1] -%}{%- endif -%}
                        {%- if metadata_row[0] == 'contract_digest' -%}{%- set contract_values.contract_digest = metadata_row[1] -%}{%- endif -%}
                    {%- endfor -%}
                    {%- if contract_values.contract_id != catalog['contract_id'] or contract_values.contract_digest != catalog['digest'] -%}
                        {{ exceptions.raise_compiler_error('Manifest-listed file does not match the fixed v1 contract metadata: ' ~ full_path) }}
                    {%- endif -%}
                    {%- set listed_schema = run_query("describe select * from parquet_scan('" ~ escaped_path ~ "', hive_partitioning=false, union_by_name=false)") -%}
                    {%- set expected_fields = catalog['families'][family] -%}
                    {%- if listed_schema.rows | length != expected_fields | length -%}
                        {{ exceptions.raise_compiler_error('Manifest-listed file schema differs from fixed v1 catalog: ' ~ full_path) }}
                    {%- endif -%}
                    {%- for index in range(expected_fields | length) -%}
                        {%- if listed_schema.rows[index][0] != expected_fields[index]['name'] or listed_schema.rows[index][1] | upper != expected_fields[index]['type'] -%}
                            {{ exceptions.raise_compiler_error('Manifest-listed file schema differs from fixed v1 catalog: ' ~ full_path) }}
                        {%- endif -%}
                    {%- endfor -%}
                    {% do run_query("insert into main.__wintap_compacted_manifest_files values ('" ~ (invocation_id | replace("'", "''")) ~ "', '" ~ family ~ "', '" ~ escaped_path ~ "')") %}
                    {%- set ns.files_inserted = ns.files_inserted + 1 -%}
                {%- endfor -%}
            {%- endif -%}
        {%- endfor -%}
        {%- set ns.latest = hour_dt -%}
    {%- endfor -%}
    {%- if ns.latest is none -%}
        {{ exceptions.raise_compiler_error('No manifest for requested start hour ' ~ start_day ~ '/' ~ start_hour) }}
    {%- endif -%}
    {%- if ns.gap is not none and ns.latest != end_dt -%}
        {%- for _ in range(((end_dt - ns.gap).total_seconds() // 3600) | int) -%}
            {%- set check_dt = ns.gap + modules.datetime.timedelta(hours=loop.index) -%}
            {%- set check_path = root ~ '/_manifests/dayPK=' ~ check_dt.strftime('%Y%m%d') ~ '/hourPK=' ~ check_dt.strftime('%H') ~ '.json' -%}
            {%- if run_query("select count(*) from glob('" ~ (check_path | replace("'", "''")) ~ "')").rows[0][0] > 0 -%}
                {{ exceptions.raise_compiler_error('Interior manifest gap at ' ~ ns.gap.strftime('%Y%m%d/%H')) }}
            {%- endif -%}
        {%- endfor -%}
    {%- endif -%}
    {%- set effective_day = ns.latest.strftime('%Y%m%d') -%}
    {%- set effective_hour = ns.latest.strftime('%H') -%}
    {% do run_query("set variable wintap_compacted_effective_end_day = '" ~ effective_day ~ "'") %}
    {% do run_query("set variable wintap_compacted_effective_end_hour = '" ~ effective_hour ~ "'") %}
    {% do log('Compacted manifest range requested=' ~ start_day ~ '/' ~ start_hour ~ '..' ~ end_day ~ '/' ~ end_hour ~ ' effective=' ~ start_day ~ '/' ~ start_hour ~ '..' ~ effective_day ~ '/' ~ effective_hour ~ ' status=' ~ ('truncated_tail' if ns.gap is not none else 'complete') ~ ' truncation=' ~ (ns.gap.strftime('%Y%m%d/%H') if ns.gap is not none else 'none') ~ ' manifests=' ~ ((ns.latest - start_dt).total_seconds() // 3600 + 1) ~ ' shards=' ~ ns.files_inserted, info=true) %}
    {% do log('Compacted manifest digests=' ~ (ns.digests | join(',')), info=true) %}
    {% do run_query("insert into main.__wintap_compacted_manifest_state values ('" ~ (invocation_id | replace("'", "''")) ~ "', '" ~ effective_day ~ "', '" ~ effective_hour ~ "', " ~ (((ns.latest - start_dt).total_seconds() // 3600 + 1) | int) ~ ")") %}
    {{ return('') }}
{%- endmacro %}

{% macro cleanup_compacted_manifest_inventory() -%}
    {%- if execute and input_mode() == 'compacted' -%}
        {% do run_query("delete from main.__wintap_compacted_manifest_files where invocation_id = '" ~ (invocation_id | replace("'", "''")) ~ "'") %}
        {% do run_query("delete from main.__wintap_compacted_manifest_state where invocation_id = '" ~ (invocation_id | replace("'", "''")) ~ "'") %}
    {%- endif -%}
    {{ return('') }}
{%- endmacro %}

{% macro validate_compacted_footer_contract() -%}
    {%- if not execute -%}{{ return('') }}{%- endif -%}
    {%- if input_mode() != 'compacted' -%}{{ return('') }}{%- endif -%}
    {%- if not compacted_window_validated() -%}
        {{ exceptions.raise_compiler_error('Set WINTAP_DBT_COMPACTED_WINDOW_VALIDATED=true only after validating completeness of the operator-selected compacted window') }}
    {%- endif -%}
    {% do resolve_compacted_manifest_window() %}
    {{ return('') }}
{%- endmacro %}
