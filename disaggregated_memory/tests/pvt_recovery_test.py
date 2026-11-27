"""Native PG14 recovery of PVT state, retired maximum starts and WAL tails."""
import argparse
import json
from pathlib import Path
import shutil
import subprocess
import tempfile
import time

import psycopg2

parser = argparse.ArgumentParser()
parser.add_argument('--pg-bin', type=Path, required=True)
parser.add_argument('--build-dir', type=Path, required=True)
args = parser.parse_args()
base = Path(tempfile.mkdtemp(prefix='dm-pvt-recovery-test-'))
data, snapshots = base / 'data', base / 'pvt'
passed = False
conn = None


def run(*argv):
    subprocess.run([str(a) for a in argv], check=True, timeout=60)


def sql(query, params=()):
    with conn.cursor() as c:
        c.execute(query, params)
        return c.fetchone()[0] if c.description else None


def start():
    global conn
    run(args.pg_bin / 'pg_ctl', '-D', data, '-l', base / 'postgres.log', '-w', 'start')
    conn = psycopg2.connect(host=str(base), user='dm_test', dbname='postgres')
    conn.autocommit = True


def stop(mode='fast'):
    global conn
    if conn:
        conn.close()
        conn = None
    run(args.pg_bin / 'pg_ctl', '-D', data, '-m', mode, '-w', 'stop')


def recovered():
    for _ in range(100):
        if sql('SELECT recovery_start()') == '0/0':
            return
        time.sleep(.1)
    raise AssertionError('PVT recovery did not finish')


def covered(rel, fork, base_lsn):
    return sql('SELECT history_covered(%s::regclass,%s,%s,pg_current_wal_insert_lsn())',
               (rel, fork, base_lsn))


try:
    run(args.pg_bin / 'initdb', '-D', data, '-U', 'dm_test', '-A', 'trust', '--no-sync')
    with (data / 'postgresql.conf').open('a') as f:
        f.write(f"\nlisten_addresses=''\nunix_socket_directories='{base}'\nshared_buffers=16MB\n"
                "shared_preload_libraries='neon'\nneon.max_file_cache_size=0\n"
                "neon.tenant_id='11111111111111111111111111111111'\n"
                "neon.timeline_id='22222222222222222222222222222222'\n"
                f"neon.dm_pvt_directory='{snapshots}'\nneon.dm_pvt_slots=16384\n"
                "neon.dm_pvt_checkpoint_interval=0\nwal_keep_size='1GB'\n")
    start()
    helper = str((args.build_dir / 'pvt_replay_test.so').resolve())
    for name, params, result, library, symbol in [
        ('save_pvt', '', 'bool', '$libdir/neon', 'neon_dm_pvt_checkpoint'),
        ('gc_pvt', 'pg_lsn', 'void', helper, 'dm_test_gc'),
        ('history_covered', 'regclass,int,pg_lsn,pg_lsn', 'bool', helper, 'dm_test_history_covered'),
        ('recovery_start', '', 'pg_lsn', '$libdir/neon', 'neon_dm_pvt_recovery_start'),
        ('history', 'oid,oid,oid,int,int,pg_lsn,pg_lsn', 'pg_lsn[]', '$libdir/neon', 'neon_dm_pvt')]:
        sql(f"CREATE FUNCTION {name}({params}) RETURNS {result} AS %s,%s LANGUAGE C", (library, symbol))
    sql('CREATE TABLE cold(i int) WITH (autovacuum_enabled=false)')
    sql('INSERT INTO cold VALUES(1)')
    cold = sql('SELECT pg_current_wal_insert_lsn()')
    sql('CREATE TABLE hot(i int) WITH (autovacuum_enabled=false)')
    sql('INSERT INTO hot VALUES(1)')
    hot_old = sql('SELECT pg_current_wal_insert_lsn()')
    sql('UPDATE hot SET i=2')
    cutoff = sql('SELECT pg_current_wal_insert_lsn()')
    sql('SELECT gc_pvt(%s)', (cutoff,))
    assert covered('cold', 0, cold)
    assert not covered('hot', 0, hot_old)
    saved_end = sql('SELECT pg_current_wal_insert_lsn()')
    saved_segment = sql('SELECT pg_walfile_name(%s)', (saved_end,))
    assert sql('SELECT save_pvt()')
    checkpoint = next(snapshots.glob('*.pvt')).read_bytes()
    # New records after the saved snapshot must be recovered even though this
    # process has already GC'd them before crashing.
    sql('CREATE TABLE tail(i int) WITH (autovacuum_enabled=false)')
    sql('INSERT INTO tail VALUES(1)')
    tail_old = sql('SELECT pg_current_wal_insert_lsn()')
    sql('UPDATE tail SET i=2')
    sql('SELECT pg_switch_wal()')
    sql('UPDATE tail SET i=3')
    tail_end = sql('SELECT pg_current_wal_insert_lsn()')
    sql('SELECT gc_pvt(%s)', (tail_end,))
    sql('CHECKPOINT')
    stop('immediate')
    start()
    recovered()
    assert covered('cold', 0, cold), 'unchanged old page lost coverage'
    assert not covered('hot', 0, hot_old), 'retired maximum was lost'
    assert covered('tail', 0, tail_old), 'WAL tail was not reconstructed'
    starts = sql("SELECT history(1663,(SELECT oid FROM pg_database WHERE datname=current_database()),"
                 "pg_relation_filenode('tail'),0,0,%s,pg_current_wal_insert_lsn())::text[]", (tail_old,))
    assert len(starts) >= 2, starts
    assert sql('SELECT i FROM tail') == 3
    assert sql('SELECT save_pvt()')
    stop()
    # Invalid files stop startup before a partial PVT can be used.
    file = next(snapshots.glob('*.pvt'))
    file.write_bytes(b'truncated checkpoint')
    failed = subprocess.run([str(args.pg_bin/'pg_ctl'), '-D', str(data),
                             '-l', str(base/'postgres.log'), '-w', 'start'], capture_output=True, text=True)
    assert failed.returncode != 0, 'truncated checkpoint was trusted'
    file.write_bytes(checkpoint)
    start()
    recovered()
    assert covered('cold', 0, cold)
    assert sql('SELECT i FROM tail') == 3
    sql('CHECKPOINT')
    stop()
    missing = data / 'pg_wal' / saved_segment
    moved = base / 'held-wal'
    missing.rename(moved)
    start()
    time.sleep(1.2)
    assert sql('SELECT recovery_start()') != '0/0'
    assert not covered('cold', 0, cold)
    moved.rename(missing)
    time.sleep(1.2)
    assert sql('SELECT recovery_start()') != '0/0', 'failed recovery unexpectedly retried'
    stop()
    start()
    recovered()
    assert covered('cold', 0, cold)
    sql("ALTER SYSTEM SET neon.dm_pvt_checkpoint_interval='100ms'")
    stop()
    start()
    recovered()
    for _ in range(100):
        if file.read_bytes() != checkpoint:
            break
        time.sleep(.1)
    else:
        raise AssertionError('periodic checkpoint did not run after SIGHUP')
    passed = True
    print('PVT_RECOVERY_TEST_PASSED', json.dumps({'tail_records': len(starts)}), flush=True)
finally:
    if (data / 'postmaster.pid').exists():
        stop('immediate')
    if passed:
        shutil.rmtree(base)
    else:
        print('Artifacts:', base, flush=True)
        if (base / 'postgres.log').exists():
            print((base / 'postgres.log').read_text()[-15000:], flush=True)
