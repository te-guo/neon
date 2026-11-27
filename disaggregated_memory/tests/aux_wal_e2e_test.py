"""Compare auxiliary-page flush WAL and recovery with DM off and both policies."""
import argparse
import json
import os
import subprocess
import time
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor

import psycopg2

parser = argparse.ArgumentParser()
parser.add_argument('--cluster', required=True, type=Path)
parser.add_argument('--neon-bin', required=True, type=Path)
parser.add_argument('--build-dir', required=True, type=Path)
parser.add_argument('--endpoint', default='e2e_off')
parser.add_argument('--dm-base-port', type=int, default=19876)
args = parser.parse_args()
cli = args.neon_bin / 'neon_local'
config = args.cluster / 'endpoints' / args.endpoint / 'postgresql.conf'
endpoint = json.loads((config.parent / 'endpoint.json').read_text())
original = config.read_text()
env = dict(os.environ, NEON_REPO_DIR=str(args.cluster), RUST_LOG='info')
servers = []
conn = None
functions = [('dm_test_read_page', 'oid,int,int', 'boolean'),
             ('dm_test_flush', 'oid', 'bigint'),
             ('dm_test_modify_aux', 'oid', 'boolean'),
             ('dm_test_lwlsn', 'oid,int,int', 'bigint'),
             ('dm_test_request_lsn', 'oid,int,int', 'bigint'),
             ('dm_test_page_state', 'oid,int,int', 'int'),
             ('dm_test_page_lsn', 'oid,int,int', 'bigint'),
             ('dm_test_hint_page', 'oid', 'void'),
             ('dm_test_flush_fail', 'oid', 'void'),
             ('dm_test_flush_pause', 'oid,bigint', 'void')]


def run(*command):
    subprocess.run([str(cli), *command], env=env, check=True, timeout=120)


def sql(query, params=None):
    with conn.cursor() as cur:
        cur.execute(query, params)
        return cur.fetchall() if cur.description else None


def connect():
    global conn
    conn = psycopg2.connect(host='127.0.0.1', port=endpoint['pg_port'], user='cloud_admin', dbname='postgres')
    conn.autocommit = True


def stop_nodes():
    for server in servers:
        server.terminate()
    for server in servers:
        server.wait(timeout=5)
    servers.clear()


def lsn_value(lsn):
    high, low = lsn.split('/')
    return (int(high, 16) << 32) | int(low, 16)


def check_flush(policy, modified):
    # Heap block 0's leaf FSM slot is in physical block 2, not root block 0.
    pages = ((1, 2 if modified else 0), (2, 0))
    old_lwlsns = [sql("SELECT dm_test_lwlsn('dm_aux_data'::regclass,%s,%s)", page)[0][0] for page in pages]
    if modified:
        assert sql("SELECT dm_test_modify_aux('dm_aux_data'::regclass)")[0][0]
        assert all(sql("SELECT dm_test_page_state('dm_aux_data'::regclass,%s,%s)", page)[0][0] == 1
                   for page in pages), (policy, 'real modification must clear fill-only')
    # Unrelated WAL must not raise the LwLSN of an unchanged cache fill.
    sql("SELECT pg_logical_emit_message(false,'dm_aux_test','lsn bound')")
    before = sql('SELECT pg_current_wal_insert_lsn()')[0][0]
    conn.notices.clear()
    backend_bytes = int(sql("SELECT dm_test_flush('dm_aux_data'::regclass)")[0][0])
    delta = int(sql('SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),%s)', (before,))[0][0])
    images = [notice.strip() for notice in conn.notices if 'was force logged' in notice]
    after_lwlsns = [sql("SELECT dm_test_lwlsn('dm_aux_data'::regclass,%s,%s)", page)[0][0] for page in pages]
    if modified:
        assert backend_bytes > 0 and len(images) >= 2, (backend_bytes, images)
        assert all(value >= lsn_value(before) for value in after_lwlsns), (before, after_lwlsns)
    else:
        assert backend_bytes == 0 and not images, (backend_bytes, images)
        assert after_lwlsns == old_lwlsns, (policy, old_lwlsns, after_lwlsns)
    assert all(sql("SELECT dm_test_page_state('dm_aux_data'::regclass,%s,%s)", page)[0][0] == 0
               for page in pages), (policy, 'successful flush must clear both flags')
    print('DM_AUX_FLUSH', {'policy': policy, 'modified': modified, 'wal_bytes': backend_bytes,
                           'global_wal_bytes': delta,
                           'full_page_records': len(images), 'old_lwlsns': old_lwlsns,
                           'new_lwlsns': after_lwlsns}, flush=True)


def check_fill_lifecycle():
    global conn
    sql('DROP TABLE IF EXISTS dm_fill_state_data')
    sql('CREATE TABLE dm_fill_state_data AS SELECT i FROM generate_series(1,100) i')
    sql('VACUUM FREEZE dm_fill_state_data')
    sql('CHECKPOINT')
    sql('CHECKPOINT')  # Put the VM page behind redo so a hint needs its FPI.
    conn.close(); conn = None
    run('endpoint', 'stop', args.endpoint)
    run('endpoint', 'start', args.endpoint)
    connect()
    state_query="SELECT dm_test_page_state('dm_fill_state_data'::regclass,2,0)"
    assert sql(state_query)[0][0] == 3
    try:
        sql("SELECT dm_test_flush_fail('dm_fill_state_data'::regclass)")
        raise AssertionError('expected injected I/O error')
    except psycopg2.Error as error:
        assert 'injected DM fill failure' in str(error), error
    assert sql(state_query)[0][0] == 3, 'failed I/O lost the dirty reason'

    reader = psycopg2.connect(host='127.0.0.1', port=endpoint['pg_port'], user='cloud_admin', dbname='postgres')
    reader.autocommit = True
    pid = reader.get_backend_pid()
    key = 0x444D0001
    old_lsn = sql("SELECT dm_test_page_lsn('dm_fill_state_data'::regclass,2,0)")[0][0]
    sql('SELECT pg_advisory_lock(%s)', (key,))
    try:
        with ThreadPoolExecutor(max_workers=1) as pool:
            def paused_flush():
                with reader.cursor() as cur:
                    cur.execute("SELECT dm_test_flush_pause('dm_fill_state_data'::regclass,%s)", (key,))
            future = pool.submit(paused_flush)
            try:
                deadline = time.monotonic() + 15
                while not sql("SELECT EXISTS(SELECT 1 FROM pg_locks WHERE pid=%s AND locktype='advisory' AND NOT granted)", (pid,))[0][0]:
                    assert not future.done(), future.result()
                    assert time.monotonic() < deadline, 'fill callback did not pause'
                    time.sleep(0.01)
                # The other backend owns output I/O and a shared page lock.
                sql("SELECT dm_test_hint_page('dm_fill_state_data'::regclass)")
                assert sql(state_query)[0][0] == 1
                new_lsn = sql("SELECT dm_test_page_lsn('dm_fill_state_data'::regclass,2,0)")[0][0]
                assert new_lsn > old_lsn, (old_lsn, new_lsn)
            finally:
                sql('SELECT pg_advisory_unlock(%s)', (key,))
            future.result(timeout=15)
    finally:
        reader.close()
    assert sql(state_query)[0][0] == 1, 'I/O completion cleared the concurrent modification'
    assert sql("SELECT dm_test_flush('dm_fill_state_data'::regclass)")[0][0] > 0
    assert sql(state_query)[0][0] == 0
    sql('DROP TABLE dm_fill_state_data')
    print('DM_FILL_REASON_LIFECYCLE_PASSED', {'hint_lsn_before': old_lsn, 'hint_lsn_after': new_lsn}, flush=True)


def check_recovered_data(policy):
    sql('SET enable_seqscan=off')
    sql('SET enable_bitmapscan=off')
    assert sql('SELECT count(*),sum(i) FROM dm_aux_data WHERE i>0')[0] == (1900, 1900 * 1901 // 2)
    plan = sql('EXPLAIN (ANALYZE, FORMAT JSON) SELECT count(*) FROM dm_aux_data WHERE i>0')[0][0][0]['Plan']
    nodes = [plan]
    index_only = []
    while nodes:
        node = nodes.pop()
        if node['Node Type'] == 'Index Only Scan':
            index_only.append(node)
        nodes.extend(node.get('Plans', []))
    assert index_only and sum(node['Heap Fetches'] for node in index_only) > 0, plan
    sql('RESET enable_seqscan')
    sql('RESET enable_bitmapscan')
    assert sql("SELECT count(*) FROM dm_aux_data WHERE payload <> CASE WHEN i<=100 THEN 'updated-'||i ELSE repeat('a',120) END")[0][0] == 0
    print('DM_AUX_RECOVERY', {'policy': policy, 'rows': 1900,
                              'index_only_heap_fetches': sum(node['Heap Fetches'] for node in index_only)}, flush=True)


try:
    run('start')
    for policy in ('disabled', 'noncovering', 'covering'):
        extra = '\nshared_buffers=16MB\nbgwriter_lru_maxpages=0\ncheckpoint_timeout=1h\nautovacuum=off\nwal_log_hints=on\nneon.max_file_cache_size=0\neffective_io_concurrency=0\nmaintenance_io_concurrency=0\n'
        seed_config = original + extra
        if policy != 'disabled':
            for port in (args.dm_base_port, args.dm_base_port + 1):
                servers.append(subprocess.Popen([str(args.build_dir / 'neon-dm-memory-server'), str(port), '1024', 'mlx5_0']))
            time.sleep(0.3)
            extra += f"neon.dm_nodes='127.0.0.1:{args.dm_base_port},127.0.0.1:{args.dm_base_port+1}'\nneon.dm_device='mlx5_0'\nneon.dm_covering=" + ('on' if policy == 'covering' else 'off') + '\n'
        # Read pre-existing storage FSM/VM pages after a cold compute restart.
        config.write_text(seed_config)
        run('endpoint', 'start', args.endpoint)
        connect()
        sql('DROP FUNCTION IF EXISTS dm_test_lwlsn(oid,int)')
        for name, arguments, result in functions:
            sql(f'DROP FUNCTION IF EXISTS {name}({arguments})')
            sql(f"CREATE FUNCTION {name}({arguments}) RETURNS {result} AS %s,%s LANGUAGE c",
                (str(args.build_dir / 'buffer_policy_test.so'), name))
        sql('DROP TABLE IF EXISTS dm_aux_data')
        sql('CREATE TABLE dm_aux_data(i int PRIMARY KEY,payload text)')
        sql("INSERT INTO dm_aux_data SELECT i,repeat('a',120) FROM generate_series(1,2000) i")
        sql('VACUUM FREEZE dm_aux_data')
        sql('CHECKPOINT')
        conn.close(); conn = None
        run('endpoint', 'stop', args.endpoint)
        config.write_text(original + extra)
        run('endpoint', 'start', args.endpoint)
        connect()
        sql('SET client_min_messages=debug5')
        for fork in (1, 2):
            assert sql("SELECT dm_test_read_page('dm_aux_data'::regclass,%s,0)", (fork,))[0][0] == (policy == 'noncovering')
            assert sql("SELECT dm_test_page_state('dm_aux_data'::regclass,%s,0)", (fork,))[0][0] == (3 if policy == 'noncovering' else 0)
        check_flush(policy, modified=False)
        check_flush(policy, modified=True)
        if policy == 'noncovering':
            check_fill_lifecycle()
        sql('SET client_min_messages=notice')
        # Recovery must also work for relations first created while DM is on,
        # rather than rely on full-page records generated by native seeding.
        sql('DROP TABLE dm_aux_data')
        sql('CREATE TABLE dm_aux_data(i int PRIMARY KEY,payload text)')
        sql("INSERT INTO dm_aux_data SELECT i,repeat('a',120) FROM generate_series(1,2000) i")
        sql('VACUUM FREEZE dm_aux_data')
        sql("UPDATE dm_aux_data SET payload='updated-'||i WHERE i<=100")
        sql('DELETE FROM dm_aux_data WHERE i>1900')
        # Do not vacuum away the dead index entries: recovery must see the VM
        # clears from normal heap WAL, rather than trust stale all-visible bits.
        conn.close(); conn = None
        stop_nodes()
        run('endpoint', 'stop', args.endpoint)
        config.write_text(original + '\nautovacuum=off\nneon.max_file_cache_size=0\n')
        run('endpoint', 'start', args.endpoint)
        connect()
        check_recovered_data(policy)
        # Missing FSM hints must be rebuildable when allocating new heap space.
        sql("INSERT INTO dm_aux_data SELECT i,'new' FROM generate_series(2001,2100) i")
        assert sql('SELECT count(*) FROM dm_aux_data')[0][0] == 2000
        sql('DROP TABLE dm_aux_data')
        for name, arguments, result in functions:
            sql(f'DROP FUNCTION {name}({arguments})')
        conn.close(); conn = None
        run('endpoint', 'stop', args.endpoint)
    print('NEON_DM_AUX_WAL_E2E_PASSED', flush=True)
finally:
    if conn:
        conn.close()
    subprocess.run([str(cli), 'endpoint', 'stop', args.endpoint], env=env, timeout=120)
    stop_nodes()
    subprocess.run([str(cli), 'stop'], env=env, timeout=120)
    config.write_text(original)
