import os, subprocess, sys, time, json
from pathlib import Path
from contextlib import closing
import psycopg2
import argparse
from concurrent.futures import ThreadPoolExecutor
parser=argparse.ArgumentParser(description='Run against an isolated Neon PG14 test cluster; starts/stops its services.')
parser.add_argument('--cluster',required=True,type=Path)
parser.add_argument('--neon-bin',required=True,type=Path)
parser.add_argument('--build-dir',required=True,type=Path)
parser.add_argument('--endpoint',default='e2e_off')
parser.add_argument('--dm-base-port',default=19876,type=int)
parser.add_argument('--covering',action='store_true')
parser.add_argument('--centralized-rat',action='store_true',help='Test centralized RAT registration and eviction.')
parser.add_argument('--lfc-mb',default=0,type=int,help='Enable this much LFC alongside DM; zero keeps the original test configuration.')
parser.add_argument('--recovery',action='store_true',help='Run the two-shard and compute restart scenarios on the isolated cluster.')
args=parser.parse_args()
repo=args.cluster
cli=args.neon_bin/'neon_local'
base=args.build_dir
endpoint=json.loads((repo/'endpoints'/args.endpoint/'endpoint.json').read_text())
config=repo/'endpoints'/args.endpoint/'postgresql.conf'
env=os.environ.copy()
env.update(NEON_REPO_DIR=str(repo), RUST_LOG='info')
original=config.read_text()
servers=[]
conn=None
secondary_config=None
secondary_original=None
secondary_name='e2e_dm_secondary'

def run(*args):
    subprocess.run([str(cli),*args],env=env,check=True,timeout=120)

def sql(query,params=None,connection=None):
    with (conn if connection is None else connection).cursor() as cur:
        cur.execute(query,params)
        return cur.fetchall() if cur.description else None

def check_contents():
    assert sql("SELECT count(*) FROM dm_stage2 WHERE payload <> CASE WHEN i<=100 THEN repeat('z',640) ELSE repeat(md5(i::text),20) END")[0][0] == 0
    check_built_index()

def check_built_index():
    # GIN uses Neon's local unlogged-build phase followed by full-page WAL.
    # Require the index both now and after DM loss / compute restart.
    sql('SET enable_seqscan=off')
    try:
        query='SELECT count(*),sum(i) FROM dm_stage2 WHERE ARRAY[i] @> ARRAY[42]'
        plan=sql('EXPLAIN (FORMAT JSON) '+query)[0][0][0]['Plan']
        pending=[plan]
        used_index=False
        while pending:
            node=pending.pop()
            used_index |= node.get('Index Name')=='dm_stage2_gin'
            pending.extend(node.get('Plans',[]))
        assert used_index,plan
        assert sql(query)==[(1,42)]
    finally:
        sql('RESET enable_seqscan')

def stats(connection=None):
    return json.loads(sql('select neon_dm_stats()',connection=connection)[0][0])

def lfc_hits():
    return sql("SELECT value FROM dm_test_perf_counters() AS p(metric text,bucket_le float8,value float8) "
               "WHERE metric='file_cache_hits_total'")[0][0]

def wait_until(predicate, timeout=25):
    deadline=time.monotonic()+timeout
    while time.monotonic()<deadline:
        if predicate(): return
        time.sleep(0.05)
    raise AssertionError(('timeout waiting for DM state',stats()))

def stop_nodes():
    for p in servers: p.terminate()
    for p in servers: p.wait(timeout=5)
    servers.clear()

def inspect(db_oid, rel_oid, sample=False):
    command = [str(base/'cache_inspect_test'),str(args.dm_base_port),endpoint['tenant_id'],endpoint['timeline_id'],str(db_oid),str(rel_oid)]
    if sample:
        command.append('--sample')
    return json.loads(subprocess.check_output(command,text=True,timeout=10))

def check_extend_policy(dm_enabled=True):
    sql('DROP TABLE IF EXISTS dm_extend')
    sql('CREATE TABLE dm_extend(i int)')
    db_oid,rel_oid=sql("SELECT (SELECT oid FROM pg_database WHERE datname=current_database()),pg_relation_filenode('dm_extend')")[0]
    dirty=sql("SELECT dm_test_extend('dm_extend'::regclass)")[0][0]
    assert dirty==(dm_enabled and not args.covering),(dm_enabled,args.covering,dirty)
    cached=inspect(db_oid,rel_oid) if dm_enabled else None
    if dm_enabled:
        assert cached['main']==(1 if args.covering else 0),(dirty,cached)
        sql('CHECKPOINT')
        wait_until(lambda:inspect(db_oid,rel_oid)['main']==1)
    assert sql('SELECT count(*) FROM dm_extend')[0][0]==0
    sql('DROP TABLE dm_extend')
    # These retain PostgreSQL's ordinary local extension behavior.
    for persistence,name in (('TEMP','dm_extend_temp'),('UNLOGGED','dm_extend_unlogged')):
        sql(f'CREATE {persistence} TABLE {name}(i int)')
        assert sql(f"SELECT dm_test_extend('{name}'::regclass)")[0][0] is False
        sql(f'DROP TABLE {name}')
    print('DM_EXTENSION_POLICY',{'dm_enabled':dm_enabled,'covering':args.covering,
                                'dirty_before_flush':dirty,'cached_before_checkpoint':cached},flush=True)

def connect(port=None):
    global conn
    conn=psycopg2.connect(host='127.0.0.1',port=port or endpoint['pg_port'],user='cloud_admin',dbname='postgres')
    conn.autocommit=True

def start_node(port):
    with open(base/f'dm-node-{port}.log','a') as log:
        command = [str(base/'neon-dm-memory-server'),str(port),'1024','mlx5_0']
        if args.centralized_rat:
            command.append('--centralized-rat')
        return subprocess.Popen(command,stdout=log,stderr=log)

def start_nodes():
    for port in (args.dm_base_port,args.dm_base_port+1):
        servers.append(start_node(port))
    time.sleep(0.3)

def start_secondary():
    global secondary_config, secondary_original
    secondary_dir=repo/'endpoints'/secondary_name
    if not secondary_dir.exists():
        run('endpoint','create','--tenant-id',endpoint['tenant_id'],'--branch-name','main','--pg-version','14',
            '--hot-standby','true','--pg-port','56433','--external-http-port','55435',
            '--internal-http-port','55436','--config-only','true',secondary_name)
    secondary_config=secondary_dir/'postgresql.conf'
    secondary_original=secondary_config.read_text()
    secondary_meta=json.loads((secondary_dir/'endpoint.json').read_text())
    assert secondary_meta['timeline_id']==endpoint['timeline_id'],secondary_meta
    secondary_config.write_text(secondary_original+f"\nneon.dm_nodes='127.0.0.1:{args.dm_base_port},127.0.0.1:{args.dm_base_port+1}'\nneon.dm_device='mlx5_0'\nneon.dm_rat_size=2048\nshared_buffers=1MB\nneon.max_file_cache_size={args.lfc_mb}MB\nneon.file_cache_size_limit={args.lfc_mb}MB\neffective_io_concurrency=0\nmaintenance_io_concurrency=0\n"+("neon.dm_covering=on\n" if args.covering else "")+("neon.dm_centralized_rat=on\n" if args.centralized_rat else ""))
    run('endpoint','start',secondary_name)
    connect(secondary_meta['pg_port'])
    return secondary_meta['pg_port']

def recovery_page(rel, block, target=None, connection=None):
    value = sql('SELECT dm_recovery_test.page(%s::regclass,0,%s,%s)', (rel,block,target), connection)
    return bytes(value[0][0])

def assert_same_page(actual, expected):
    if actual != expected:
        offsets = [i for i, (a,b) in enumerate(zip(actual, expected)) if a != b]
        raise AssertionError((actual[:24].hex(), expected[:24].hex(), len(offsets),
                              [(i, actual[i], expected[i]) for i in offsets[:16]]))

def rat_offset(rel, block, connection=None):
    return sql('SELECT dm_recovery_test.rat_offset(%s::regclass,%s)', (rel,block), connection)[0][0]

def check_one_shard_down(db_oid):
    # Use populated heap pages with a known physical baseline. Vacuumed pages
    # from the churn workload can differ in hint fields and unused free space.
    rel = 'dm_recovery_test.shards'
    sql(f'CREATE TABLE {rel} WITH (autovacuum_enabled=false) AS '
        "SELECT i, repeat(md5(i::text),8) AS payload FROM generate_series(1,2400) i")
    sql('CHECKPOINT')
    rel_oid = sql('SELECT pg_relation_filenode(%s::regclass)', (rel,))[0][0]
    wait_until(lambda: all(inspect(db_oid, rel_oid, sample=True)['samples']))
    sql('SELECT dm_recovery_test.evict(%s::regclass,0,0,NULL)',(rel,))
    samples = inspect(db_oid, rel_oid, sample=True)['samples']
    assert all(samples), samples
    target = sql('SELECT pg_current_wal_insert_lsn()')[0][0]
    expected = [recovery_page(rel, s['block'], target) for s in samples]
    for i, s in enumerate(samples):
        wait_until(lambda: rat_offset(rel, s['block']) == s['offset'])
        assert_same_page(recovery_page(rel, s['block']), expected[i])
    sql('SELECT dm_recovery_test.evict(%s::regclass,0,0,NULL)',(rel,))
    servers[0].kill()
    servers[0].wait(timeout=5)
    before = stats()
    assert_same_page(recovery_page(rel, samples[0]['block']), expected[0])
    down = stats()
    assert down['storage_hits'] > before['storage_hits'] and down['errors'] > before['errors'], (before, down)
    assert_same_page(recovery_page(rel, samples[1]['block']), expected[1])
    assert stats()['memory_hits'] > down['memory_hits'], (down, stats())
    tid = f"({samples[0]['block']},1)"
    updated = sql(f'UPDATE {rel} SET i=-i WHERE ctid=%s::tid RETURNING i', (tid,))
    assert len(updated) == 1 and updated[0][0] < 0
    servers[0] = start_node(args.dm_base_port)
    time.sleep(0.3)
    # No new reads of this relation since the failed node restarted.
    after = inspect(db_oid, rel_oid, sample=True)['samples']
    assert after[0] is None and after[1] is not None, after
    assert sql(f'SELECT i FROM {rel} WHERE i < 0') == updated
    print('DM_ONE_SHARD_DOWN', {'storage_block':samples[0]['block'], 'surviving_dm_block':samples[1]['block'],
                                'restarted_shard_empty':True, 'page_bytes_compared':len(expected[0])}, flush=True)

def cache_probe(db_oid, rel_oid, primary):
    rel = 'dm_recovery_test.probe'
    deadline = time.monotonic() + 25
    while time.monotonic() < deadline:
        # A first best-effort write may have failed on a QP left over from
        # the shard outage. Drive a real storage read/flush after reconnect.
        sql('SELECT dm_recovery_test.evict(%s::regclass,0,0,NULL)',(rel,),primary)
        recovery_page(rel, 0, connection=primary)
        sql('SELECT dm_recovery_test.evict(%s::regclass,0,0,NULL)',(rel,),primary)
        sample = inspect(db_oid, rel_oid, sample=True)['samples']
        if any(sample):
            # The next UPDATE should change the resident PG buffer without a
            # storage read republishing a new covering image of the old page.
            recovery_page(rel, 0, connection=primary)
            retained = inspect(db_oid, rel_oid, sample=True)['samples']
            if any(retained):
                return retained
        time.sleep(.1)
    raise AssertionError('failed to cache probe block 0 on the memory nodes')

def verify_rebuilt_rat(name, old_start, old_slot, db_oid, rel_oid, target, state, oracle):
    rel = 'dm_recovery_test.probe'
    assert sql('SELECT pg_postmaster_start_time()')[0][0] != old_start
    # Check the remote bytes and the new compute's local address before its
    # first shared-buffer read of the probe can refill either copy.
    retained = inspect(db_oid, rel_oid, sample=True)['samples']
    assert retained == old_slot, (name, old_slot, retained)
    sample = next(s for s in retained if s is not None)
    assert sample['block'] == 0
    wait_until(lambda: rat_offset(rel, 0) == sample['offset'] and stats()['rat_syncs'] > 0)
    expected = recovery_page(rel, 0, target, oracle)
    before = stats()
    assert_same_page(recovery_page(rel, 0), expected)
    after = stats()
    assert after['fetches'] > before['fetches'] and after['version_misses'] > before['version_misses'], (before,after)
    assert after['storage_hits'] > before['storage_hits'], (before,after)
    assert sql('SELECT id, value FROM dm_recovery_test.probe ORDER BY id') == [(1,state)]
    print('DM_COMPUTE_RECOVERY', {'endpoint':name, 'offset':sample['offset'], 'retained_crc':sample['crc'],
                                  'target':target, 'page_bytes_compared':len(expected), 'visible_value':state}, flush=True)

def restart_primary_with_writer():
    rejected = {}
    with ThreadPoolExecutor(max_workers=1) as pool:
        startup = pool.submit(run, 'endpoint', 'start', args.endpoint)
        deadline = time.monotonic() + 120
        while time.monotonic() < deadline:
            if startup.done():
                startup.result()
            try:
                with closing(psycopg2.connect(host='127.0.0.1',port=endpoint['pg_port'],user='cloud_admin',
                                              dbname='postgres',connect_timeout=1)) as probe:
                    probe.autocommit = True
                    rows = sql('INSERT INTO dm_recovery_test.first_write VALUES (pg_is_in_recovery()) '
                               'RETURNING in_recovery', connection=probe)
                    assert rows == [(False,)], rows
                    break
            except (psycopg2.OperationalError, psycopg2.errors.ReadOnlySqlTransaction) as error:
                if error.pgcode not in (None, '57P03', '25006'):
                    raise
                reason = error.pgcode or 'connection unavailable'
                rejected[reason] = rejected.get(reason, 0) + 1
                time.sleep(.05)
        else:
            raise AssertionError(('primary did not accept a write after recovery', rejected))
        startup.result()
    print('DM_PRIMARY_FIRST_WRITE', {'rejections':rejected, 'in_recovery':False}, flush=True)

def check_primary_restart(db_oid):
    rel = 'dm_recovery_test.probe'
    sql('CREATE TABLE dm_recovery_test.first_write(in_recovery boolean NOT NULL)')
    sql(f'CREATE TABLE {rel}(id int PRIMARY KEY, value int) WITH (autovacuum_enabled=false)')
    sql(f'INSERT INTO {rel} VALUES (1,10)')
    sql(f'VACUUM FREEZE {rel}')
    sql('CHECKPOINT')
    rel_oid = sql('SELECT pg_relation_filenode(%s::regclass)', (rel,))[0][0]
    old_slot = cache_probe(db_oid, rel_oid, conn)
    old_start = sql('SELECT pg_postmaster_start_time()')[0][0]
    sql(f'UPDATE {rel} SET value=20 WHERE id=1')
    writer = psycopg2.connect(host='127.0.0.1',port=endpoint['pg_port'],user='cloud_admin',dbname='postgres')
    try:
        sql(f'INSERT INTO {rel} VALUES (2,99)', connection=writer)
        # Flush even the open transaction's WAL to the storage service.
        target = sql('SELECT pg_current_wal_insert_lsn()')[0][0]
        recovery_page(rel, 0, target)
        conn.close()
        run('endpoint','stop',args.endpoint,'--mode','immediate')
    finally:
        writer.close()
    restart_primary_with_writer()
    connect()
    assert sql('SELECT pg_is_in_recovery()') == [(False,)]
    target = sql('SELECT pg_current_wal_insert_lsn()')[0][0]
    with closing(psycopg2.connect(host='127.0.0.1',port=endpoint['pg_port'],user='cloud_admin',dbname='postgres')) as oracle:
        verify_rebuilt_rat(args.endpoint, old_start, old_slot, db_oid, rel_oid, target, 20, oracle)
    assert sql(f'UPDATE {rel} SET value=30 WHERE id=1 RETURNING value') == [(30,)]
    return rel_oid

def check_all_shards_down(primary, db_oid, rel_oid):
    rel = 'dm_recovery_test.probe'
    stop_nodes()
    before = stats(primary)
    sql('SELECT dm_recovery_test.evict(%s::regclass,0,0,NULL)',(rel,),primary)
    assert sql(f'UPDATE {rel} SET value=33 WHERE id=1 RETURNING value', connection=primary) == [(33,)]
    sql('CHECKPOINT', connection=primary)
    target = sql('SELECT pg_current_wal_flush_lsn()', connection=primary)[0][0]
    wait_until(lambda: sql('SELECT pg_last_wal_replay_lsn() >= %s::pg_lsn',(target,)) == [(True,)])
    assert sql(f'SELECT id,value FROM {rel}') == [(1,33)]
    down = stats(primary)
    assert down['errors'] > before['errors'] and down['storage_hits'] > before['storage_hits'], (before,down)
    start_nodes()
    assert inspect(db_oid, rel_oid)['main'] == 0
    wait_until(lambda: rat_offset(rel, 0, primary) is None and rat_offset(rel, 0) is None)
    assert sql(f'UPDATE {rel} SET value=34 WHERE id=1 RETURNING value', connection=primary) == [(34,)]
    cache_probe(db_oid, rel_oid, primary)
    sql('SELECT dm_recovery_test.evict(%s::regclass,0,0,NULL)',(rel,),primary)
    wait_until(lambda: rat_offset(rel, 0, primary) is not None)
    before_read = stats(primary)
    assert sql(f'SELECT id,value FROM {rel}', connection=primary) == [(1,34)]
    assert stats(primary)['memory_hits'] > before_read['memory_hits']
    print('DM_ALL_SHARDS_DOWN', {'commit_seen_on_standby':33,'target':target,
                                 'empty_after_restart':True,'dm_hit_after_refill':34}, flush=True)

def check_secondary_restart(port, db_oid, rel_oid):
    rel = 'dm_recovery_test.probe'
    primary = psycopg2.connect(host='127.0.0.1',port=endpoint['pg_port'],user='cloud_admin',dbname='postgres')
    primary.autocommit = True
    try:
        sql(f'UPDATE {rel} SET value=31', connection=primary)
        sql('CHECKPOINT', connection=primary)
        target = sql('SELECT pg_current_wal_flush_lsn()', connection=primary)[0][0]
        wait_until(lambda: sql('SELECT pg_last_wal_replay_lsn() >= %s::pg_lsn',(target,)) == [(True,)])
        old_slot = cache_probe(db_oid, rel_oid, primary)
        old_start = sql('SELECT pg_postmaster_start_time()')[0][0]
        conn.close()
        run('endpoint','stop',secondary_name,'--mode','immediate')
        assert sql(f'UPDATE {rel} SET value=32 RETURNING value', connection=primary) == [(32,)]
        target = sql('SELECT pg_current_wal_flush_lsn()', connection=primary)[0][0]
        before_restart = inspect(db_oid, rel_oid, sample=True)['samples']
        assert before_restart == old_slot, ('retained page changed while standby was offline', old_slot, before_restart)
        run('endpoint','start',secondary_name)
        connect(port)
        assert sql('SELECT pg_is_in_recovery()') == [(True,)]
        wait_until(lambda: sql('SELECT pg_last_wal_replay_lsn() >= %s::pg_lsn',(target,)) == [(True,)])
        verify_rebuilt_rat(secondary_name, old_start, old_slot, db_oid, rel_oid, target, 32, primary)
        try:
            sql(f'UPDATE {rel} SET value=99')
        except psycopg2.errors.ReadOnlySqlTransaction:
            pass
        else:
            raise AssertionError('restarted standby accepted UPDATE')
        assert sql(f'SELECT value FROM {rel}', connection=primary) == [(32,)]
        check_all_shards_down(primary, db_oid, rel_oid)
    finally:
        primary.close()

try:
    buffers = '8MB' if args.recovery else '1MB'
    config.write_text(original+f"\nneon.dm_nodes='127.0.0.1:{args.dm_base_port},127.0.0.1:{args.dm_base_port+1}'\nneon.dm_device='mlx5_0'\nneon.dm_rat_size=2048\nshared_buffers={buffers}\nneon.max_file_cache_size={args.lfc_mb}MB\nneon.file_cache_size_limit={args.lfc_mb}MB\neffective_io_concurrency=0\nmaintenance_io_concurrency=0\nbgwriter_lru_maxpages=0\ncheckpoint_timeout=1h\n"+("neon.dm_covering=on\n" if args.covering else "")+("neon.dm_centralized_rat=on\n" if args.centralized_rat else ""))
    start_nodes()
    run('start')
    run('endpoint','start',args.endpoint)
    conn=psycopg2.connect(host='127.0.0.1',port=endpoint['pg_port'],user='cloud_admin',dbname='postgres')
    conn.autocommit=True
    sql("CREATE OR REPLACE FUNCTION neon_dm_stats() RETURNS text AS '$libdir/neon','neon_dm_stats' LANGUAGE c")
    if args.lfc_mb:
        sql("CREATE OR REPLACE FUNCTION dm_test_perf_counters() RETURNS SETOF record "
            "AS '$libdir/neon','neon_get_perf_counters' LANGUAGE c")
        assert sql("SELECT setting::int FROM pg_settings WHERE name='neon.file_cache_size_limit'")[0][0] == args.lfc_mb
    assert sql('show neon.dm_covering')[0][0] == ('on' if args.covering else 'off')
    assert sql('SHOW neon.dm_centralized_rat') == [('on' if args.centralized_rat else 'off',)]
    if args.centralized_rat:
        primary = conn
        # Start the replica before generating the test WAL so its PVT
        # covers the pages being compared, as with the prepared PVT in
        # the multi-compute experiments.
        start_secondary()
        secondary = conn
        conn = primary
        try:
            assert sql('SHOW neon.dm_centralized_rat',connection=secondary) == [('on',)]
            sql('DROP TABLE IF EXISTS dm_centralized_test')
            sql("CREATE TABLE dm_centralized_test AS SELECT i, repeat(md5(i::text),20) AS payload FROM generate_series(1,6000) i")
            sql('VACUUM FREEZE dm_centralized_test')
            sql('CHECKPOINT')
            target = sql('SELECT pg_current_wal_flush_lsn()')[0][0]
            expected = (6000, 6000*6001//2, 6000*640)
            query = 'SELECT count(*),sum(i),sum(length(payload)) FROM dm_centralized_test'
            for _ in range(3):
                assert sql(query)[0] == expected
            s = stats()
            assert s['registers'] > 0 and s['unregisters'] > 0 and s['hits'] > 0 and s['writes'] > 0, s
            assert s['rat_syncs'] == 0 and s['access_batches'] == 0 and s['errors'] == 0, s
            print('DM_CENTRALIZED_PRIMARY',s,flush=True)
            wait_until(lambda:sql('SELECT pg_last_wal_replay_lsn() >= %s::pg_lsn', (target,), secondary)[0][0])
            for _ in range(3):
                assert sql(query,connection=secondary)[0] == expected
            s = stats(secondary)
            assert s['registers'] > 0 and s['unregisters'] > 0 and s['hits'] > 0, s
            assert s['rat_syncs'] == 0 and s['access_batches'] == 0 and s['errors'] == 0, s
            print('DM_CENTRALIZED_SECONDARY',s,flush=True)
        finally:
            secondary.close()
        print('NEON_DM_CENTRALIZED_RAT_E2E_PASSED',flush=True)
        sys.exit(0)
    if args.recovery:
        print('DM_RECOVERY_CONFIG', {'covering':args.covering,'pvt_gc':sql('SHOW neon.dm_pvt_gc')[0][0],
                                     'data_checksums':sql('SHOW data_checksums')[0][0]}, flush=True)
        sql('DROP SCHEMA IF EXISTS dm_recovery_test CASCADE')
        sql('CREATE SCHEMA dm_recovery_test')
        for name, signature, result, symbol in [
            ('rat_offset','oid,int','bigint','dm_test_rat_offset'),
            ('page','oid,int,int,pg_lsn','bytea','dm_test_page'),
            ('evict','oid,int,int,bytea','void','dm_test_seed_dm'),
        ]:
            sql(f'CREATE FUNCTION dm_recovery_test.{name}({signature}) RETURNS {result} AS %s,%s LANGUAGE C',
                (str(base/'pvt_replay_test.so'),symbol))
        db_oid = sql('SELECT oid FROM pg_database WHERE datname=current_database()')[0][0]
        check_one_shard_down(db_oid)
        probe_oid = check_primary_restart(db_oid)
        conn.close()
        port = start_secondary()
        check_secondary_restart(port, db_oid, probe_oid)
        conn.close()
        connect()
        sql('DROP SCHEMA dm_recovery_test CASCADE')
        print('NEON_DM_RECOVERY_E2E_PASSED', flush=True)
        sys.exit(0)
    sql("CREATE OR REPLACE FUNCTION dm_test_extend(oid) RETURNS boolean AS %s,'dm_test_extend' LANGUAGE c",
        (str(base/'buffer_policy_test.so'),))
    print('data_checksums',sql('show data_checksums'),'covering',sql('show neon.dm_covering'),flush=True)
    # Reserve exactly both nodes' capacity; backends/reconnects must attach to
    # the same slices, rather than allocating another array for each QP.
    allocations=dict(sql("SELECT name,size FROM pg_shmem_allocations WHERE name LIKE 'DM %'"))
    assert allocations['DM index-to-PageID map']==2048*52,allocations
    assert allocations['DM page array offsets']==2*16,allocations
    assert 'DM address-to-PageID map' not in allocations,allocations
    print('DM_SHARED_REVERSE_ARRAY',allocations,flush=True)
    # Inspect the dirty bit after a cold storage read of a frozen page. Hint
    # bits are already set, and background writing is disabled for this check.
    sql('CREATE EXTENSION IF NOT EXISTS pg_buffercache')
    sql('DROP TABLE IF EXISTS dm_policy')
    sql('CREATE TABLE dm_policy AS SELECT i FROM generate_series(1,32) i')
    sql('VACUUM FREEZE dm_policy')
    sql('CHECKPOINT')
    policy_db,policy_rel=sql("SELECT (SELECT oid FROM pg_database WHERE datname=current_database()),pg_relation_filenode('dm_policy')")[0]
    conn.close();conn=None
    run('endpoint','stop',args.endpoint)
    stop_nodes();start_nodes()
    run('endpoint','start',args.endpoint)
    connect()
    dirty_query=f'SELECT isdirty FROM pg_buffercache WHERE reldatabase={policy_db} AND relfilenode={policy_rel} AND relforknumber=0 AND relblocknumber=0'
    sql(dirty_query) # warm the inspection query's catalogs
    assert sql('SELECT sum(i) FROM dm_policy')[0][0]==528
    dirty=sql(dirty_query)
    assert dirty==[(not args.covering,)],(args.covering,dirty,stats())
    cached=inspect(policy_db,policy_rel)
    assert (cached['main']>0)==args.covering,(args.covering,cached,stats())
    sql('CHECKPOINT')
    wait_until(lambda:inspect(policy_db,policy_rel)['main']>0)
    print('DM_BUFFER_POLICY',{'covering':args.covering,'dirty_after_storage_read':dirty,'cached_before_checkpoint':cached},flush=True)
    check_extend_policy()
    sql('DROP TABLE IF EXISTS dm_stage2')
    sql("CREATE TABLE dm_stage2 AS SELECT i, repeat(md5(i::text),20) AS payload FROM generate_series(1,12000) i")
    sql('VACUUM FREEZE dm_stage2')
    sql('CHECKPOINT')
    wait_until(lambda:stats()['rat_entries']>500)
    expected=(12000,12000*12001//2,12000*640)
    for _ in range(3):
        assert sql('SELECT count(*),sum(i),sum(length(payload)) FROM dm_stage2')[0]==expected
    s=stats(); print('DM_ON',s,flush=True)
    assert s['hits']>0 and s['writes']>0 and s['errors']==0,s
    assert s['rat_syncs']>0 and s['local_hits']>0 and s['storage_hits']+s.get('lfc_hits',0)>0,s
    assert s['registers']==s['unregisters']==0,s
    assert s['access_batches'] < s['hits']/2,s
    # A fresh backend must reuse addresses learned by the first backend.
    other=psycopg2.connect(host='127.0.0.1',port=endpoint['pg_port'],user='cloud_admin',dbname='postgres')
    other.autocommit=True
    try:
        with other.cursor() as cur:
            cur.execute('select neon_dm_stats()')
            before=json.loads(cur.fetchone()[0])
            assert before['rat_entries']>500,before
            cur.execute('SELECT count(*),sum(i),sum(length(payload)) FROM dm_stage2')
            assert cur.fetchone()==expected
            cur.execute('select neon_dm_stats()')
            after=json.loads(cur.fetchone()[0])
            assert after['rat_hits']-before['rat_hits']>500,(before,after)
            assert after['hits']>before['hits'],(before,after)
            print('DM_SHARED_RAT_NEW_BACKEND',before,after,flush=True)
    finally:
        other.close()

    def concurrent_reader(_):
        with psycopg2.connect(host='127.0.0.1',port=endpoint['pg_port'],user='cloud_admin',dbname='postgres') as reader:
            with reader.cursor() as cur:
                cur.execute('SELECT count(*),sum(i),sum(length(payload)) FROM dm_stage2')
                assert cur.fetchone()==expected
                cur.execute('select neon_dm_stats()')
                return json.loads(cur.fetchone()[0])
    with ThreadPoolExecutor(max_workers=2) as pool:
        print('DM_SHARED_RAT_CONCURRENT',list(pool.map(concurrent_reader,range(2))),flush=True)
    sql('CREATE INDEX dm_stage2_gin ON dm_stage2 USING gin ((ARRAY[i]))')
    check_built_index()
    print('DM_UNLOGGED_BUILD_GIN_PASSED',flush=True)
    sql("UPDATE dm_stage2 SET payload=repeat('z',640) WHERE i <= 100")
    sql('DELETE FROM dm_stage2 WHERE i > 11900')
    sql('CHECKPOINT')
    for _ in range(2):
        assert sql('SELECT count(*),sum(i),sum(length(payload)) FROM dm_stage2')[0]==(11900,11900*11901//2,11900*640)
        assert sql("SELECT count(*) FROM dm_stage2 WHERE payload=repeat('z',640)")[0][0]==100
    sql('VACUUM FREEZE dm_stage2')
    sql('CHECKPOINT')
    db_oid, rel_oid = sql("SELECT (SELECT oid FROM pg_database WHERE datname=current_database()),pg_relation_filenode('dm_stage2')")[0]
    check_contents()
    forks=inspect(db_oid,rel_oid)
    assert forks['fsm']>0 and forks['vm']>0,forks
    print('DM_FORKS',forks,flush=True)
    # Force LRU reuse with more unique pages than the two nodes can retain.
    sql('DROP TABLE IF EXISTS dm_churn')
    sql("CREATE TABLE dm_churn AS SELECT i,repeat(md5(i::text),20) AS payload FROM generate_series(1,40000) i")
    sql('CHECKPOINT')
    before_sync=stats()['rat_syncs']
    wait_until(lambda:stats()['rat_syncs']>before_sync)
    assert stats()['rat_entries']<=2048,stats()
    print('DM_RAT_EVICTION_BOUND',stats()['rat_entries'],flush=True)
    for _ in range(3):
        check_contents()
    sql('CHECKPOINT')
    before_sync=stats()['rat_syncs']
    wait_until(lambda:stats()['rat_syncs']>before_sync)
    blocks=inspect(db_oid,rel_oid)['blocks'][:2]
    assert len(blocks)==2 and max(blocks)<500,blocks
    before_invalid=stats()['invalid']
    for block in map(str,blocks):
        subprocess.run([str(base/'corrupt_page_test'),str(args.dm_base_port),endpoint['tenant_id'],endpoint['timeline_id'],str(db_oid),str(rel_oid),block],check=True,timeout=10)
    assert sql('SELECT count(*),sum(i),sum(length(payload)) FROM dm_stage2')[0]==(11900,11900*11901//2,11900*640)
    assert stats()['invalid']>=before_invalid+2,stats()
    check_contents()
    print('DM_CORRUPT_FALLBACK',stats(),flush=True)
    before_lfc = lfc_hits() if args.lfc_mb else 0
    before_outage = stats()
    stop_nodes()
    for _ in range(2):
        assert sql('SELECT count(*),sum(i),sum(length(payload)) FROM dm_stage2')[0]==(11900,11900*11901//2,11900*640)
    check_contents()
    s=stats();print('DM_DOWN',s,flush=True);assert s['errors']>0,s
    if args.lfc_mb:
        delta_lfc = lfc_hits() - before_lfc
        user_lfc_hits = s['lfc_hits'] + s['index_lfc_hits'] - before_outage['lfc_hits'] - before_outage['index_lfc_hits']
        assert delta_lfc > 0 and user_lfc_hits > 0 and before_outage['hits'] > 0, (delta_lfc,user_lfc_hits,before_outage)
        print('DM_LFC_COEXIST',{'lfc_mb':args.lfc_mb,'lfc_hits_during_dm_outage':delta_lfc,
                               'user_lfc_hits_during_dm_outage':user_lfc_hits,
                               'dm_hits_before_outage':before_outage['hits'],
                               'updated_contents_verified':True},flush=True)
    start_nodes();time.sleep(1.1)
    before=stats()['hits']
    wait_until(lambda:stats()['rat_entries']<100)
    for _ in range(3):
        assert sql('SELECT count(*),sum(i),sum(length(payload)) FROM dm_stage2')[0]==(11900,11900*11901//2,11900*640)
    wait_until(lambda:stats()['rat_entries']>500)
    assert sql('SELECT count(*),sum(i),sum(length(payload)) FROM dm_stage2')[0]==(11900,11900*11901//2,11900*640)
    check_contents()
    print('DM_RECONNECTED',stats(),flush=True)
    assert stats()['hits']>before
    conn.close();conn=None
    run('endpoint','stop',args.endpoint)
    # With the primary stopped and both nodes empty, every target relation
    # page appearing in DM must have been published by this secondary.
    stop_nodes();start_nodes()
    start_secondary()
    assert sql('SELECT pg_is_in_recovery()')[0][0]
    for _ in range(3):
        assert sql('SELECT count(*),sum(i),sum(length(payload)) FROM dm_stage2')[0]==(11900,11900*11901//2,11900*640)
    check_contents()
    wait_until(lambda:stats()['writes']>0 and inspect(db_oid,rel_oid)['main']>0)
    print('DM_SECONDARY_WRITES',stats(),inspect(db_oid,rel_oid),flush=True)
    conn.close();conn=None
    run('endpoint','stop',secondary_name)
    secondary_config.write_text(secondary_original)
    config.write_text(original)
    run('endpoint','start',args.endpoint)
    conn=psycopg2.connect(host='127.0.0.1',port=endpoint['pg_port'],user='cloud_admin',dbname='postgres');conn.autocommit=True
    assert sql('SELECT count(*),sum(i),sum(length(payload)) FROM dm_stage2')[0]==(11900,11900*11901//2,11900*640)
    check_contents()
    check_extend_policy(dm_enabled=False)
    sql('DROP FUNCTION dm_test_extend(oid)')
    if args.lfc_mb:
        sql('DROP FUNCTION dm_test_perf_counters()')
    print('DM_DISABLED',stats(),flush=True)
    assert stats()['hits']==0
    print('NEON_DM_E2E_PASSED',flush=True)
finally:
    if conn: conn.close()
    for p in servers:
        p.terminate();p.wait(timeout=5)
    subprocess.run([str(cli),'endpoint','stop',args.endpoint],env=env,timeout=60)
    if secondary_config is not None:
        subprocess.run([str(cli),'endpoint','stop',secondary_name],env=env,timeout=60)
        secondary_config.write_text(secondary_original)
    subprocess.run([str(cli),'stop'],env=env,timeout=60)
    config.write_text(original)
