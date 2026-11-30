"""Execute current gold models, preserving lifetime identity through name changes."""
from pathlib import Path
import duckdb
import pytest
from .test_network_activity_sql import connection, insert_activity, render as render_network

pytestmark = pytest.mark.contract

DBT = Path(__file__).resolve().parents[1] / 'wintap_dbt'


def render(name):
    import jinja2
    env = jinja2.Environment(undefined=jinja2.StrictUndefined)
    env.globals['ref'] = lambda name: name
    return env.from_string((DBT / 'models/gold' / (name + '.sql')).read_text()).render()


@pytest.mark.parametrize('spelling', ['title', 'upper', 'lower'])
def test_file_name_changes_keep_one_lifetime_and_conserve_counters(spelling):
    with duckdb.connect(':memory:') as c:
        c.execute('''create table process_file as select 'agent' agent_id, 'host' hostname,
          'fork-image' process_name, 'hash' pid_hash, 123 os_pid, 'Read' activity_type,
          100::bigint bytes_requested, 2::bigint event_count, 1 num_raw_rows,
          'file' file_hash, '/file' filename, timestamp '2026-10-23' first_seen,
          timestamp '2026-10-23' last_seen''')
        c.execute("insert into process_file select 'other-agent',hostname,'exec-image',pid_hash,os_pid,'Write',200,3,1,file_hash,filename,first_seen,last_seen+interval '1 second' from process_file")
        c.execute("insert into process_file select agent_id,hostname,process_name,pid_hash,os_pid,'Open',0,1,1,file_hash,filename,first_seen,last_seen from process_file limit 1")
        if spelling == 'upper':
            c.execute('update process_file set activity_type=upper(activity_type)')
        elif spelling == 'lower':
            c.execute('update process_file set activity_type=lower(activity_type)')
        row = c.execute('select * from (' + render('process_file_summary') + ')').fetchone()
        result = dict(zip([d[0] for d in c.description], row))
        assert result['process_name'] == 'exec-image'
        assert result['Read_Events'] == 2 and result['Write_Events'] == 3 and result['Open_Events'] == 1
        assert result['Read_Bytes'] == 100 and result['Write_Bytes'] == 200
        assert result['num_raw_rows'] == 3
        assert c.execute('select count(*) from (' + render('process_file_summary') + ')').fetchone()[0] == 1


@pytest.mark.parametrize('elapsed,expected', [('11 hours 27 minutes 0.123 seconds', 41220.123),
                                              ('1.3 seconds', 1.3), ('0 seconds', 0), (None, None)])
def test_duration_expression_uses_full_elapsed_seconds(elapsed, expected):
    sql = render('process_summary')
    # Execute the model's actual select expression, not a duplicate formula.
    expression = next(line.strip().rstrip(',') for line in sql.splitlines() if ' duration_seconds' in line)
    with duckdb.connect(':memory:') as c:
        c.execute('create table p as select timestamp \'2026-10-23\' process_started, timestamp \'2026-10-23\' + cast(? as interval) process_term', [elapsed])
        assert c.execute('select ' + expression + ' from p').fetchone()[0] == expected


def test_network_name_changes_keep_one_lifetime_and_conserve_counters(connection):
    insert_activity(connection, 'TcpIpSend')
    connection.execute('create table process_conn_incr as ' + render_network(DBT / 'models/silver/process_conn_incr.sql'))
    connection.execute("insert into process_conn_incr select * replace ('exec-image' as process_name, last_seen+interval '1 second' as last_seen) from process_conn_incr")
    connection.execute('create table process_net_conn as ' + render_network(DBT / 'models/silver/process_net_conn.sql'))
    connection.execute("update process_net_conn set agent_id='other-agent', hostname='other-host' where process_name='exec-image'")
    result = connection.execute('select count(*),sum(net_total_events),sum(tcp_send_count),sum(net_send_size),max(num_agent_id),max(num_hostname),max(num_process_name) from (' + render('process_net_summary') + ')').fetchone()
    assert result == (1, 14, 14, 200, 2, 2, 2)


def test_all_activity_summaries_collapse_metadata_variants_to_pid_hash():
    with duckdb.connect(':memory:') as c:
        c.execute("""create table process_file as select
          'agent-a' agent_id, 'host-a' hostname, 'first-image' process_name,
          'same-hash' pid_hash, 42 os_pid, 'Read' activity_type, 100::bigint bytes_requested,
          2::bigint event_count, 1 num_raw_rows, 'file-a' file_hash, '/a' filename,
          timestamp '2026-10-23' first_seen, timestamp '2026-10-23' last_seen
          union all select 'agent-b','host-b','second-image','same-hash',43,'Write',
          200::bigint,3::bigint,1,'file-b','/b',timestamp '2026-10-24',timestamp '2026-10-24'""")
        file_summary = render_network(DBT / 'models/gold/process_file_summary.sql')
        file_row = c.execute('select count(*),sum(Read_Events),sum(Write_Events),max(num_agent_id),max(num_hostname),max(num_os_pid),max(num_process_name) from (' + file_summary + ')').fetchone()
        assert file_row == (1, 2, 3, 2, 2, 2, 2)

        c.execute("""create table process_registry as select
          'agent-a' agent_id, 'host-a' hostname, 'same-hash' pid_hash, 42 os_pid,
          'first-image' process_name, 'READ' activity_type, 2::bigint event_count,
          timestamp '2026-10-23' first_seen, timestamp '2026-10-23' last_seen
          union all select 'agent-b','host-b','same-hash',43,'second-image','WRITE',
          3::bigint,timestamp '2026-10-24',timestamp '2026-10-24'""")
        registry_summary = render_network(DBT / 'models/gold/process_registry_summary.sql')
        registry_row = c.execute('select count(*),sum(total_activity_types),max(num_agent_id),max(num_hostname),max(num_os_pid),max(num_process_name) from (' + registry_summary + ')').fetchone()
        assert registry_row == (1, 5, 2, 2, 2, 2)

        c.execute("""create table process_image_load as select
          'agent-a' agent_id, 'host-a' hostname, 'same-hash' pid_hash, 42 os_pid,
          'Unknown' process_name, '/a.dll' filename, 1 num_load, 0 num_unload,
          timestamp '2026-10-23' first_seen, timestamp '2026-10-23' last_seen
          union all select 'agent-b','host-b','same-hash',43,'svchost.exe','/b.dll',
          1,0,timestamp '2026-10-24',timestamp '2026-10-24'""")
        image_summary = render_network(DBT / 'models/gold/process_image_load_summary.sql')
        image_row = c.execute('select count(*),max(len(dlls)),sum(num_load),sum(num_unload),max(num_agent_id),max(num_hostname),max(num_os_pid),max(num_process_name) from (' + image_summary + ')').fetchone()
        assert image_row == (1, 2, 2, 0, 2, 2, 2, 2)


def test_host_summary_collapses_metadata_variants_to_hostname():
    from .test_network_activity_sql import render as render_sql

    with duckdb.connect(':memory:') as c:
        c.execute("""create table stg_raw_host as select
          'host' hostname, 'agent-a' agentid, 'Windows' os, 'version-a' osversion,
          'x64' arch, 4 processorcount, 2000 processorspeed, true hasbattery,
          'domain-a' "domain", 2 domainrole, 1700000000 eventtime, 1699990000 lastboot,
          'sensor-a' wintapversion, 'etl-a' etlversion
          union all select 'host','agent-b','Windows','version-b','x64',4,2000,true,
          'domain-b',2,1700000100,1699990000,'sensor-a','etl-a'""")
        sql = render_sql(DBT / 'models/silver/host.sql')
        row = c.execute('select count(*),max(num_agent_id),max(num_os_version),max(num_ad_domain),len(max(agent_ids)) from (' + sql + ')').fetchone()
        assert row == (1, 2, 2, 2, 2)
