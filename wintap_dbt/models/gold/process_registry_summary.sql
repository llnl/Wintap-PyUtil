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
    sum(case when activity_type = 'READ' then event_count else 0 end) reads,
    sum(case when activity_type = 'WRITE' then event_count else 0 end) writes,
    sum(case when activity_type = 'CREATEKEY' then event_count else 0 end) createkeys,
    sum(case when activity_type = 'DELETEKEY' then event_count else 0 end) deletekeys,
    sum(case when activity_type = 'DELETEVALUE' then event_count else 0 end) deletevalues,
    min(first_seen) first_seen,
    max(last_seen) last_seen,
    sum(event_count) total_activity_types
from {{ ref('process_registry') }}
group by pid_hash
