select
    any_value(agent_id) agent_id,
    any_value(hostname) hostname,
    pid_hash,
    any_value(os_pid) os_pid,
    any_value(process_name) process_name,
    count(distinct agent_id) num_agent_id,
    count(distinct hostname) num_hostname,
    count(distinct os_pid) num_os_pid,
    count(distinct process_name) num_process_name,
    sum(num_load) num_load,
    sum(num_unload) num_unload,
    list_sort(list(distinct filename)) dlls,
    len(dlls) num_uniq_files,
    min(first_seen) first_seen,
    max(last_seen) last_seen
from {{ ref('process_image_load') }}
group by pid_hash
