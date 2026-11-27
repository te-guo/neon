"""PG14 compute PVT against pg_waldump, and real RDMA replay against GetPage@LSN."""
import argparse
import json
import os
import re
import struct
import subprocess
import time
import tempfile
from contextlib import ExitStack, closing
from io import StringIO
from pathlib import Path

import psycopg2

parser = argparse.ArgumentParser()
parser.add_argument('--cluster', type=Path, required=True)
parser.add_argument('--neon-bin', type=Path, required=True)
parser.add_argument('--build-dir', type=Path, required=True)
parser.add_argument('--pg-bin', type=Path, required=True)
parser.add_argument('--endpoint', default='e2e_off')
parser.add_argument('--secondary', default='e2e_dm_secondary')
parser.add_argument('--pvt-gc-only', action='store_true')
parser.add_argument('--pvt-recovery-only', action='store_true')
parser.add_argument('--lfc-only', action='store_true', help='Check DM and LFC hits without the full WAL opcode suite.')
args = parser.parse_args()
cli = args.neon_bin / 'neon_local'
env = dict(os.environ, NEON_REPO_DIR=str(args.cluster), RUST_LOG='info')

def run(*command, check=True):
    subprocess.run([cli, *command], env=env, check=check, timeout=90)

def directory(name):
    return args.cluster / 'endpoints' / name

def connect(name):
    cfg = json.loads((directory(name) / 'endpoint.json').read_text())
    conn = psycopg2.connect(host='127.0.0.1', port=cfg['pg_port'], user='cloud_admin', dbname='postgres')
    conn.autocommit = True
    return conn

def sql(conn, query, params=()):
    with conn.cursor() as cursor:
        cursor.execute(query, params)
        if cursor.description:
            return cursor.fetchone()[0]

def page(conn, block, lsn=None, fork=0, rel='dm_pvt_test.t'):
    return bytes(sql(conn, 'SELECT dm_pvt_test.page(%s::regclass,%s,%s,%s)', (rel, fork, block, lsn)))

def waldump(conn, lo, hi):
    first=sql(conn,'SELECT pg_walfile_name(%s::pg_lsn + 1)',(lo,))
    cmd = [args.pg_bin/'pg_waldump','-p',directory(args.endpoint)/'pgdata/pg_wal',
           '-s',lo,'-e',hi,first]
    return subprocess.check_output(cmd,text=True).splitlines()

def number(lsn):
    high, low = lsn.split('/')
    return int(high, 16) << 32 | int(low, 16)

def versions(conn, tag, block, lo, hi, fork=0):
    query = 'SELECT dm_pvt_test.history(%s,%s,%s,%s,%s,%s,%s)::text[]'
    return [number(lsn) for lsn in sql(conn, query, (*tag, fork, block, lo, hi))]

def lsn_text(value):
    return f'{value >> 32:X}/{value & 0xffffffff:X}'

def stats(conn):
    return json.loads(sql(conn, 'SELECT dm_pvt_test.stats()'))

def seed(conn, image, block=0, fork=0, rel='dm_pvt_test.t'):
    sql(conn, 'SELECT dm_pvt_test.seed(%s::regclass,%s,%s,%s)', (rel, fork, block, image))
    wait_for_rat(conn)
    # Flushing a dirty buffer can enqueue an asynchronous DM write. Republish
    # the requested image after the RAT sync; this fork is already evicted.
    sql(conn, 'SELECT dm_pvt_test.seed(%s::regclass,%s,%s,%s)', (rel, fork, block, image))

def wait_for_rat(conn):
    # The adaptive worker may take up to 10 seconds. Wait for a complete
    # snapshot that started after the synchronous write was acknowledged.
    initial = stats(conn)['rat_syncs']
    for _ in range(500):
        sql(conn,'SELECT dm_pvt_test.request_rat_sync()')
        if stats(conn)['rat_syncs'] >= initial + 2:
            return
        time.sleep(.05)
    raise AssertionError('RAT worker did not publish the seeded slot')

def other_redo(conn, tag):
    sql(conn,'CREATE TABLE dm_pvt_test.am(i int, p point, a int[]) WITH (autovacuum_enabled=false)')
    def insert(first,last):
        sql(conn,'INSERT INTO dm_pvt_test.am SELECT i,point(mod(i,17),mod(i,37)),ARRAY[mod(i,53)] FROM generate_series(%s,%s)i',(first,last))
    insert(1,250)
    indexes={'hash':'hash(i)', 'gin':'gin(a) WITH (fastupdate=off)', 'gist':'gist(p)',
             'spgist':'spgist(p)', 'brin':'brin(i) WITH (pages_per_range=1)'}
    rels=[]
    for name,spec in indexes.items():
        sql(conn,f'CREATE INDEX {name}_i ON dm_pvt_test.am USING {spec}')
        rels.append('dm_pvt_test.'+name+'_i')
    sql(conn,'CREATE SEQUENCE dm_pvt_test.seq')
    rels.append('dm_pvt_test.seq')
    sql(conn,"SELECT nextval('dm_pvt_test.seq')")
    rels.append('dm_pvt_test.am')
    old_sizes={rel:sql(conn,'SELECT pg_relation_size(%s::regclass)/8192',(rel,)) for rel in rels}
    lo=sql(conn,'SELECT pg_current_wal_flush_lsn()')
    insert(251,520)
    sql(conn,"SELECT brin_summarize_new_values('dm_pvt_test.brin_i')")
    sql(conn,"SELECT setval('dm_pvt_test.seq',2000)")
    sql(conn,"SELECT dm_pvt_test.generic_update('dm_pvt_test.am'::regclass)")
    hi=sql(conn,'SELECT pg_current_wal_flush_lsn()')
    records=waldump(conn,lo,hi)
    checks=[]
    for rel in rels:
        relid=sql(conn,'SELECT pg_relation_filenode(%s::regclass)',(rel,))
        physical='/'.join(map(str,(*tag[:2],relid)))
        candidates={}
        for line in records:
            if rel=='dm_pvt_test.am' and 'Generic' not in line:
                continue
            for match in re.finditer(r'rel '+physical+r' blk (\d+)',line):
                block=int(match[1])
                if block<old_sizes[rel]:
                    candidates[block]=candidates.get(block,0)+1
        assert candidates, (rel,old_sizes[rel])
        block=max(candidates,key=candidates.get)
        old=page(conn,block,lo,rel=rel)
        wanted=page(conn,block,hi,rel=rel)
        assert old!=wanted, (rel,block,'unchanged')
        checks.append((rel,block,old,wanted))
    for rel,block,old,wanted in checks:
        seed(conn,old,block=block,rel=rel)
        with closing(connect(args.endpoint)) as read:
            before=stats(read)
            actual=page(read,block,rel=rel)
            after=stats(read)
            assert actual==wanted and after['replayed']>before['replayed'], (rel,block,before,after,
                [(i,a,b) for i,(a,b) in enumerate(zip(actual,wanted)) if a!=b][:16])
            print('Page Server byte comparison passed for',rel,'block',block,flush=True)

def gin_delete_redo(conn, tag):
    # One common key builds a posting tree with several leaves. VACUUM can
    # unlink an empty interior leaf without deleting either edge of the tree.
    sql(conn, 'CREATE TABLE dm_pvt_test.postings (a int[]) WITH (autovacuum_enabled=false)')
    sql(conn, 'INSERT INTO dm_pvt_test.postings SELECT ARRAY[1] FROM generate_series(1,40000)')
    rel = 'dm_pvt_test.postings_i'
    sql(conn, 'CREATE INDEX postings_i ON dm_pvt_test.postings USING gin(a)')
    sql(conn, 'DELETE FROM dm_pvt_test.postings')
    lo = sql(conn, 'SELECT pg_current_wal_insert_lsn()')
    sql(conn, 'VACUUM (INDEX_CLEANUP ON, TRUNCATE OFF) dm_pvt_test.postings')
    hi = sql(conn, 'SELECT pg_current_wal_insert_lsn()')
    page(conn, 0, hi, rel=rel)  # GetPage at hi flushes the complete VACUUM WAL range.
    relid = sql(conn, 'SELECT pg_relation_filenode(%s::regclass)', (rel,))
    physical = '/'.join(map(str, (*tag[:2], relid)))
    for line in waldump(conn, lo, hi):
        if 'desc: DELETE_PAGE' not in line:
            continue
        ref = re.search(r'blkref #0: rel ' + physical + r' blk (\d+)([^,]*)', line)
        if ref and 'FPW' not in ref[2]:
            block = int(ref[1])
            start = re.search(r'lsn: ([0-9A-F]+/[0-9A-F]+)', line)[1]
            break
    else:
        raise AssertionError('expected a GIN DELETE_PAGE delta on the deleted block')

    old = page(conn, block, start, rel=rel)
    wanted = page(conn, block, hi, rel=rel)
    assert old != wanted
    seed(conn, old, block=block, rel=rel)
    with closing(connect(args.endpoint)) as read:
        before = stats(read)['replayed']
        assert page(read, block, rel=rel) == wanted, ('GIN DELETE_PAGE', block)
        assert stats(read)['replayed'] > before, ('GIN DELETE_PAGE fell back', block)
    print('GIN DELETE_PAGE delta matches Page Server on deleted posting-tree block', block, flush=True)

def check_wal_delta(conn, db_tag, rel, lo, manager, opcode, block_ids=(0,)):
    """Replay exactly one identified WAL delta on each requested main-fork block."""
    hi = sql(conn, 'SELECT pg_current_wal_insert_lsn()')
    page(conn, 0, hi, rel=rel)  # Flush through hi before invoking pg_waldump.
    tag = (*db_tag, sql(conn, 'SELECT pg_relation_filenode(%s::regclass)', (rel,)))
    physical = '/'.join(map(str, tag))
    ref_pattern = rf'blkref #(\d+): rel {physical} blk (\d+)\b( FPW)?'
    records = waldump(conn, lo, hi)
    for record in reversed(records):
        if not record.startswith(f'rmgr: {manager} ') or f'desc: {opcode} ' not in record:
            continue
        refs = {int(ref): int(block) for ref, block, image in re.findall(ref_pattern, record)
                if not image}
        if all(ref in refs for ref in block_ids):
            break
    else:
        raise AssertionError((rel, manager, opcode, block_ids, 'no matching WAL delta', records[-8:]))

    start = re.search(r'lsn: ([0-9A-F]+/[0-9A-F]+)', record)[1]
    assert len({refs[ref] for ref in block_ids}) == len(block_ids), record
    for ref in block_ids:
        block = refs[ref]
        label = f'{manager} {opcode} ref #{ref} block {block}'
        old = page(conn, block, start, rel=rel)
        wanted = page(conn, block, hi, rel=rel)
        high, low = struct.unpack_from('=II', old)
        base = (high << 32) | low
        assert 0 < base <= number(start) and old != wanted, label
        assert versions(conn, tag, block, lsn_text(base), hi) == [number(start)], label
        seed(conn, old, block=block, rel=rel)
        with closing(connect(args.endpoint)) as read:
            before = stats(read)
            actual = page(read, block, rel=rel)
            after = stats(read)
        assert actual == wanted, (label, [(i, a, b) for i, (a, b) in
                                         enumerate(zip(actual, wanted)) if a != b][:8])
        assert after['replayed'] == before['replayed'] + 1, (label, before, after)
        assert after['replay_records'] == before['replay_records'] + 1, (label, before, after)
        print('Single WAL delta matches Page Server:', label, flush=True)


def opcode_redo(conn, db_tag):
    heap = 'dm_pvt_test.wal_heap'
    sql(conn, f'CREATE TABLE {heap}(i int PRIMARY KEY, p point) WITH (autovacuum_enabled=false)')
    sql(conn, f'INSERT INTO {heap} VALUES (1, point(1,1))')
    for name, spec in [('hash', 'hash(i)'), ('gist', 'gist(p)'), ('spgist', 'spgist(p)')]:
        sql(conn, f'CREATE INDEX wal_{name} ON {heap} USING {spec}')
    gin = 'dm_pvt_test.wal_gin'
    sql(conn, f'CREATE INDEX wal_gin ON {heap} USING gin ((ARRAY[i])) WITH (fastupdate=on)')

    lo = sql(conn, 'SELECT pg_current_wal_insert_lsn()')
    sql(conn, f'INSERT INTO {heap} VALUES (2, point(2,2))')
    check_wal_delta(conn, db_tag, heap, lo, 'Heap', 'INSERT')
    check_wal_delta(conn, db_tag, heap + '_pkey', lo, 'Btree', 'INSERT_LEAF')
    check_wal_delta(conn, db_tag, 'dm_pvt_test.wal_hash', lo, 'Hash', 'INSERT', (0, 1))
    check_wal_delta(conn, db_tag, 'dm_pvt_test.wal_gist', lo, 'Gist', 'PAGE_UPDATE')
    check_wal_delta(conn, db_tag, 'dm_pvt_test.wal_spgist', lo, 'SPGist', 'ADD_LEAF')

    for statement, opcode in [
        (f'SELECT i FROM {heap} WHERE i=1 FOR UPDATE', 'LOCK'),
        (f'DELETE FROM {heap} WHERE i=1', 'DELETE'),
        (f'INSERT INTO {heap} VALUES (3, point(3,3)) ON CONFLICT DO NOTHING', 'HEAP_CONFIRM'),
    ]:
        lo = sql(conn, 'SELECT pg_current_wal_insert_lsn()')
        sql(conn, statement)
        check_wal_delta(conn, db_tag, heap, lo, 'Heap', opcode)

    lo = sql(conn, 'SELECT pg_current_wal_insert_lsn()')
    with conn.cursor() as cursor:
        cursor.copy_expert(f'COPY {heap}(i) FROM STDIN', StringIO('4\n5\n6\n'))
    check_wal_delta(conn, db_tag, heap, lo, 'Heap2', 'MULTI_INSERT')

    # Append to the existing pending-list tail, then merge into the entry tree
    # and unlink the pending page. Check both block roles for each list change.
    lo = sql(conn, 'SELECT pg_current_wal_insert_lsn()')
    sql(conn, f'INSERT INTO {heap} VALUES (7, point(7,7))')
    check_wal_delta(conn, db_tag, gin, lo, 'Gin', 'UPDATE_META_PAGE', (0, 1))
    lo = sql(conn, 'SELECT pg_current_wal_insert_lsn()')
    cleaned = sql(conn, 'SELECT gin_clean_pending_list(%s::regclass)', (gin,))
    assert cleaned > 0, 'expected a pending page to be removed'
    check_wal_delta(conn, db_tag, gin, lo, 'Gin', 'INSERT')
    check_wal_delta(conn, db_tag, gin, lo, 'Gin', 'DELETE_LISTPAGE', (0, 1))

    lo = sql(conn, 'SELECT pg_current_wal_insert_lsn()')
    sql(conn, f'VACUUM (INDEX_CLEANUP ON, TRUNCATE OFF) {heap}')
    check_wal_delta(conn, db_tag, heap + '_pkey', lo, 'Btree', 'VACUUM')
    check_wal_delta(conn, db_tag, 'dm_pvt_test.wal_spgist', lo, 'SPGist', 'VACUUM_ROOT')

    # Seven uncompressed tuples fill the first page. Growing its first tuple
    # forces an UPDATE from that page into the already populated second page.
    move = 'dm_pvt_test.wal_move'
    sql(conn, f'CREATE TABLE {move}(i int, v text) WITH (autovacuum_enabled=false)')
    sql(conn, f'ALTER TABLE {move} ALTER COLUMN v SET STORAGE PLAIN')
    sql(conn, f"INSERT INTO {move} SELECT i, repeat('x',1000) FROM generate_series(1,8)i")
    lo = sql(conn, 'SELECT pg_current_wal_insert_lsn()')
    sql(conn, f"UPDATE {move} SET v=repeat('y',1800) WHERE i=1")
    check_wal_delta(conn, db_tag, move, lo, 'Heap', 'UPDATE', (0, 1))

    brin = 'dm_pvt_test.wal_brin'
    sql(conn, f'CREATE INDEX wal_brin ON {move} USING brin(i) WITH (pages_per_range=1)')
    lo = sql(conn, 'SELECT pg_current_wal_insert_lsn()')
    sql(conn, 'SELECT brin_desummarize_range(%s::regclass, 0)', (brin,))
    check_wal_delta(conn, db_tag, brin, lo, 'BRIN', 'DESUMMARIZE', (0, 1))
    lo = sql(conn, 'SELECT pg_current_wal_insert_lsn()')
    sql(conn, 'SELECT brin_summarize_range(%s::regclass, 0)', (brin,))
    check_wal_delta(conn, db_tag, brin, lo, 'BRIN', 'INSERT', (1,))
    check_wal_delta(conn, db_tag, brin, lo, 'BRIN', 'SAMEPAGE_UPDATE')


def check_wal_segments(conn):
    rel = 'dm_pvt_test.segments'
    sql(conn, 'CREATE TABLE dm_pvt_test.segments(i int) WITH (autovacuum_enabled=false)')
    sql(conn, 'INSERT INTO dm_pvt_test.segments VALUES (1)')
    base = page(conn, 0, sql(conn, 'SELECT pg_current_wal_insert_lsn()'), rel=rel)
    sql(conn, 'SELECT dm_pvt_test.generic_update(%s::regclass)', (rel,))
    first = sql(conn, 'SELECT pg_walfile_name(pg_current_wal_insert_lsn())')
    sql(conn, 'SELECT pg_switch_wal()')
    sql(conn, 'SELECT dm_pvt_test.generic_update(%s::regclass)', (rel,))
    target = sql(conn, 'SELECT pg_current_wal_insert_lsn()')
    assert sql(conn, 'SELECT pg_walfile_name(%s::pg_lsn)', (target,)) != first
    expected = page(conn, 0, target, rel=rel)
    assert base != expected

    seed(conn, base, rel=rel)
    with closing(connect(args.endpoint)) as read:
        before = stats(read)
        assert page(read, 0, rel=rel) == expected
        assert stats(read)['replay_records'] >= before['replay_records'] + 2
    print('Local replay across two WAL segments matches Page Server', flush=True)

    # Let PostgreSQL recycle the older segment after the replication slot advances.
    first_path = directory(args.endpoint) / 'pgdata' / 'pg_wal' / first
    for _ in range(10):
        sql(conn, 'CHECKPOINT')
        if not first_path.exists():
            break
        time.sleep(.2)
    assert not first_path.exists(), f'checkpoint retained {first}'
    seed(conn, base, rel=rel)
    with closing(connect(args.endpoint)) as read:
        before = stats(read)
        assert page(read, 0, rel=rel) == expected
        after = stats(read)
        assert after['version_misses'] > before['version_misses']
        assert after['replayed'] == before['replayed']
    print('Recycled WAL segment: normal read returns the complete Page Server page', flush=True)


def check_lfc_fallback(conn):
    sql(conn, 'SELECT pg_reload_conf()')
    for _ in range(100):
        if sql(conn, "SELECT setting::int FROM pg_settings WHERE name='neon.file_cache_size_limit'") == 64:
            break
        time.sleep(.05)
    else:
        raise AssertionError('LFC was not enabled')

    rel = 'dm_pvt_test.partial'
    target = sql(conn, 'SELECT pg_current_wal_flush_lsn()')
    future = bytearray(page(conn, 0, target, rel=rel))
    struct.pack_into('=II', future, 0, 0x7fffffff, 0xfffffff8)
    seed(conn, bytes(future), rel=rel)
    # Read the reference from Page Server and put its full image in the LFC.
    target = sql(conn, 'SELECT pg_current_wal_flush_lsn()')
    expected = page(conn, 0, target, rel=rel)
    with closing(connect(args.endpoint)) as read:
        before = stats(read)
        plan = sql(read, '''EXPLAIN (ANALYZE, FILECACHE, FORMAT JSON)
            SELECT 1 WHERE dm_pvt_test.page(%s::regclass, 0, 0, NULL) = %s''',
            (rel, expected))[0]['Plan']
        after = stats(read)
        assert (plan['Actual Rows'], plan['File Cache Hits']) == (1, 1), (
            plan['Actual Rows'], plan['File Cache Hits'], plan['File Cache Misses'])
        assert after['version_misses'] > before['version_misses'] and after['replayed'] == before['replayed']
    print('Future page: rejected DM page replaced by complete LFC page', flush=True)
    # Both caches remain enabled. A valid DM page must still hit normally.
    seed(conn, expected, rel=rel)
    with closing(connect(args.endpoint)) as read:
        before = stats(read)
        assert page(read, 0, rel=rel) == expected
        after = stats(read)
        assert after['hits'] > before['hits'] and after['replayed'] == before['replayed'], (before, after)
    print('LFC_DM_READS_PASSED: LFC fallback and valid DM hit return the same full page', flush=True)


def check_standby(primary, standby):
    rel = 'dm_pvt_test.replica'
    sql(primary, f'CREATE TABLE {rel}(i int PRIMARY KEY, v text) WITH (fillfactor=70, autovacuum_enabled=false)')
    sql(primary, f"INSERT INTO {rel} SELECT i, repeat(md5(i::text),32) FROM generate_series(1,16)i")
    sql(primary, f'VACUUM FREEZE {rel}')
    lo = sql(primary, 'SELECT pg_current_wal_insert_lsn()')
    old_heap = page(primary, 0, lo, rel=rel)
    old_vm = page(primary, 0, lo, fork=2, rel=rel)
    assert old_vm[24] & 1
    sql(primary, f'DELETE FROM {rel} WHERE i=1')
    deleted = sql(primary, 'SELECT pg_current_wal_insert_lsn()')
    for _ in range(300):
        if sql(standby, 'SELECT pg_last_wal_replay_lsn() >= %s::pg_lsn', (deleted,)):
            break
        time.sleep(.05)
    else:
        raise AssertionError('standby did not replay DELETE')

    with ExitStack() as stack:
        sql(standby, 'SELECT pg_wal_replay_pause()')
        stack.callback(sql, standby, 'SELECT pg_wal_replay_resume()')
        sql(primary, "SELECT pg_logical_emit_message(false,'dm_standby','pause barrier')")
        for _ in range(300):
            if sql(standby, 'SELECT pg_get_wal_replay_pause_state()') == 'paused':
                break
            time.sleep(.05)
        else:
            raise AssertionError('standby did not pause')
        target = sql(standby, 'SELECT pg_last_wal_replay_lsn()')
        oid = sql(primary, 'SELECT %s::regclass::oid', (rel,))
        sql(standby, 'PREPARE read_dm_block(oid,int) AS SELECT dm_pvt_test.page($1,$2,0,NULL)')
        def read(fork):
            return bytes(sql(standby, 'EXECUTE read_dm_block(%s,%s)', (oid, fork)))

        expected = page(primary, 0, target, rel=rel)
        expected_vm = page(primary, 0, target, fork=2, rel=rel)
        assert old_heap != expected and not expected_vm[24] & 1
        sql(primary, f"UPDATE {rel} SET v='ahead of standby' WHERE i=2")
        future = page(primary, 0, sql(primary, 'SELECT pg_current_wal_insert_lsn()'), rel=rel)
        high, low = struct.unpack_from('=II', future)
        assert (high << 32 | low) > number(target)
        # Evict both target blocks from this standby before publishing fixtures.
        # neon_test_evict releases each block after its last pin.
        read(0)
        read(2)
        seed(primary, page(primary, 1, target, rel=rel), block=1, rel=rel)
        meta = json.loads((directory(args.secondary) / 'endpoint.json').read_text())
        db = sql(primary, 'SELECT oid FROM pg_database WHERE datname=current_database()')
        filenode = sql(primary, 'SELECT pg_relation_filenode(%s)', (oid,))
        for label, candidate, fork, wanted in [
            ('current', expected, 0, expected), ('old heap', old_heap, 0, expected),
            ('future', future, 0, expected), ('bad checksum', expected, 0, expected),
            ('wrong key', expected, 0, expected), ('old VM', old_vm, 2, expected_vm)
        ]:
            seed(primary, candidate, fork=fork, rel=rel)
            wait_for_rat(standby)
            if label == 'bad checksum':
                subprocess.run([args.build_dir/'corrupt_page_test', '19876', meta['tenant_id'],
                                meta['timeline_id'], str(db), str(filenode), '0', '1'], check=True)
            before = stats(standby)
            if label == 'wrong key':
                sql(standby, 'SELECT dm_pvt_test.stale_address(%s)', (oid,))
            actual = read(fork)
            after = stats(standby)
            assert actual == wanted, (label, target)
            # ReadBuffer's per-source counters exclude catalog lookups made
            # by the SQL fixture. Only the requested user page counts here.
            from_dm = label in ('current', 'old heap', 'old VM')
            assert after['memory_hits'] - before['memory_hits'] == int(from_dm), (label, before, after)
            assert after['storage_hits'] - before['storage_hits'] == int(not from_dm), (label, before, after)
            if label in ('old heap', 'old VM'):
                assert after['replayed'] == before['replayed'] + 1, (label, before, after)
            elif label == 'current':
                assert after['replayed'] == before['replayed']
            elif label == 'future':
                assert after['version_misses'] > before['version_misses']
            else:
                assert after['invalid'] > before['invalid']
            print('Standby', label, 'matches GetPage at paused replay LSN', target, flush=True)

        # Exercise the narrow in-progress replay boundary deterministically.
        # This backend already has a healthy DM connection; its candidate is
        # valid at the paused target, but the primary has produced later WAL.
        ahead = sql(primary, 'SELECT pg_current_wal_flush_lsn()')
        assert number(ahead) > number(target)
        seed(primary, expected, rel=rel)
        wait_for_rat(standby)
        before = stats(standby)
        assert read(0) == expected
        assert stats(standby)['memory_hits'] == before['memory_hits'] + 1
        assert sql(standby, 'SELECT dm_pvt_test.read_ahead(%s,0,%s)', (oid, ahead))
        assert read(0) == expected
        assert sql(standby, 'SELECT pg_last_wal_replay_lsn()') == target
        print(f'STANDBY_DM_AHEAD_REQUEST_PASSED: request {ahead} > replay {target}; '
              'declined without RDMA fetch or caller-page changes', flush=True)

        # Reproduce the index-only scan itself with a stale all-visible bit.
        sql(standby, 'SET enable_seqscan=off')
        sql(standby, 'SET enable_bitmapscan=off')
        query = f'SELECT count(*) FROM {rel} WHERE i=1'
        assert 'Index Only Scan' in json.dumps(sql(standby, 'EXPLAIN (FORMAT JSON) ' + query))
        seed(primary, old_vm, fork=2, rel=rel)
        wait_for_rat(standby)
        assert sql(standby, query) == 0
        sql(standby, 'SET enable_indexonlyscan=off')
        assert sql(standby, query) == 0
        try:
            sql(standby, f"UPDATE {rel} SET v='standby' WHERE i=2")
        except psycopg2.errors.ReadOnlySqlTransaction:
            pass
        else:
            raise AssertionError('standby accepted UPDATE')
        assert sql(primary, f'SELECT v FROM {rel} WHERE i=2') == 'ahead of standby'
        assert sql(standby, 'SELECT pg_last_wal_replay_lsn()') == target
        print('STANDBY_DM_E2E_PASSED: index-only and heap scans both return zero, standby remains read-only', flush=True)

    for _ in range(300):
        if sql(standby, 'SELECT pg_last_wal_replay_lsn() >= %s::pg_lsn', (ahead,)):
            break
        time.sleep(.05)
    else:
        raise AssertionError('standby did not catch up after replay resumed')
    assert sql(standby, f'SELECT v FROM {rel} WHERE i=2') == 'ahead of standby'
    print('Standby resumed replay and returned the later committed value', flush=True)


def check_standby_pending(primary):
    rel = 'dm_pvt_test.pending_replica'
    sql(primary, f'CREATE TABLE {rel}(i int) WITH (autovacuum_enabled=false)')
    sql(primary, f'INSERT INTO {rel} VALUES (1),(2)')
    sql(primary, f'VACUUM FREEZE {rel}')
    sql(primary, 'CHECKPOINT')
    lo = sql(primary, 'SELECT pg_current_wal_insert_lsn()')
    tag = (1663, sql(primary, 'SELECT oid FROM pg_database WHERE datname=current_database()'),
           sql(primary, 'SELECT pg_relation_filenode(%s::regclass)', (rel,)))

    def wait_for_replay(standby, target):
        for _ in range(300):
            if sql(standby, 'SELECT pg_last_wal_replay_lsn() >= %s::pg_lsn', (target,)):
                return
            time.sleep(.05)
        raise AssertionError(f'standby did not reach {target}')

    with ExitStack() as stack:
        run('endpoint', 'start', args.secondary)
        stack.callback(run, 'endpoint', 'stop', args.secondary, check=False)
        standby = stack.enter_context(closing(connect(args.secondary)))
        wait_for_replay(standby, lo)
        assert page(standby, 0, fork=2, rel=rel)[24] & 1
        query = 'SELECT dm_pvt_test.pending_start(%s::regclass,%s)'
        for fork in (0, 2):
            assert number(sql(standby, query, (rel, fork))) == 0
        sql(primary, f'DELETE FROM {rel} WHERE i=1')
        hi = sql(primary, 'SELECT pg_current_wal_insert_lsn()')
        wait_for_replay(standby, hi)
        vm_starts = versions(primary, tag, 0, lo, hi, fork=2)
        assert len(vm_starts) == 1
        for conn in (primary, standby):
            for fork in (0, 2):
                assert number(sql(conn, query, (rel, fork))) == vm_starts[0]
        assert not (page(standby, 0, fork=2, rel=rel)[24] & 1)
        print(f'Primary and standby retained DELETE start {lsn_text(vm_starts[0])} on heap and VM', flush=True)


def check_gc(conn):
    min_age_ms = int(sql(conn, "SELECT setting FROM pg_settings WHERE name='neon.dm_pvt_gc_min_age'"))
    gc_wait_iterations = (min_age_ms + 60000 + 249) // 250
    cold = 'dm_pvt_test.cold'
    hot = 'dm_pvt_test.hot'
    stale = 'dm_pvt_test.stale'
    before_create = sql(conn, 'SELECT pg_current_wal_insert_lsn()')
    for rel in (hot, cold, stale):
        sql(conn, f'CREATE TABLE {rel}(i int) WITH (autovacuum_enabled=false)')
        sql(conn, f'INSERT INTO {rel} VALUES (1)')
    lo = sql(conn, 'SELECT pg_current_wal_insert_lsn()')
    unchanged = page(conn, 0, lo, rel=cold)
    initial = page(conn, 0, lo, rel=hot)
    stale_initial = page(conn, 0, lo, rel=stale)
    sql(conn, f'UPDATE {stale} SET i=2')
    seed(conn, unchanged, rel=cold)
    for i in range(65):
        if i == 38:
            sql(conn, "SELECT pg_logical_emit_message(false,'dm_gc','advance WAL without changing the page')")
        sql(conn, 'SELECT dm_pvt_test.generic_update(%s::regclass)', (hot,))
    hi = sql(conn, 'SELECT pg_current_wal_insert_lsn()')
    expected = page(conn, 0, hi, rel=hot)
    assert expected != initial
    tag = (1663, sql(conn, 'SELECT oid FROM pg_database WHERE datname=current_database()'),
           sql(conn, 'SELECT pg_relation_filenode(%s::regclass)', (hot,)))
    history = versions(conn, tag, 0, lo, hi)
    assert len(history) == 65, history
    incarnation = versions(conn, tag, -1, before_create, lo)
    assert incarnation, 'expected a relation creation marker before the page updates'

    def read_unchanged():
        hits = misses = read_us = 0
        for _ in range(32):
            # Evict only from shared buffers. Covering refills the DM slot
            # naturally after a fallback; never overwrite it in this loop.
            sql(conn, 'SELECT dm_pvt_test.seed(%s::regclass,0,0,NULL)', (cold,))
            before = stats(conn)
            assert page(conn, 0, rel=cold) == unchanged
            after = stats(conn)
            hits += after['memory_hits'] - before['memory_hits']
            misses += after['storage_hits'] - before['storage_hits']
            read_us += after['memory_us'] - before['memory_us'] + after['storage_us'] - before['storage_us']
        return hits, misses, read_us

    before_gc = read_unchanged()
    cutoff = lsn_text(history[38])
    # This image includes every update before cutoff, and needs all the
    # retained records starting exactly at cutoff.
    base = page(conn, 0, cutoff, rel=hot)
    high, low = struct.unpack_from('=II', base)
    assert history[37] < (high << 32 | low) < history[38]
    sql(conn, 'SELECT dm_pvt_test.gc(%s)', (cutoff,))
    assert versions(conn, tag, 0, lo, hi) == history[38:]
    after_gc = read_unchanged()
    print(f'Unchanged page, 32 shared-buffer misses: before GC {before_gc}, after GC {after_gc} '
          f'(DM hits, storage reads, total buffer read us for user relations); '
          f'all 64 pages match GetPage@LSN. Cutoff {cutoff}', flush=True)
    assert before_gc[:2] == (32, 0) and after_gc[:2] == (32, 0)
    # A late old image must not hide an update that GC has already retired.
    # Query the row as well as the page bytes to reproduce the former wrong
    # result (1 instead of 2). The second read uses a separate backend.
    stale_expected = page(conn, 0, hi, rel=stale)
    for _ in range(2):
        seed(conn, stale_initial, rel=stale)
        with closing(connect(args.endpoint)) as read:
            before = stats(read)
            assert page(read, 0, rel=stale) == stale_expected
            assert sql(read, f'SELECT i FROM {stale}') == 2
            after = stats(read)
            assert after['version_misses'] > before['version_misses']
            assert after['storage_hits'] > before['storage_hits']
            assert after['replay_records'] == before['replay_records']
    print('Per-page GC summary rejected late stale images; SQL returned 2 after storage fallback', flush=True)
    # Evict a correct current DM image through the real sharded LRU. The
    # compute's retired per-page start must survive remote slot reuse.
    seed(conn, stale_expected, rel=stale)
    meta = json.loads((directory(args.endpoint) / 'endpoint.json').read_text())
    db = sql(conn, 'SELECT oid FROM pg_database WHERE datname=current_database()')
    filenode = sql(conn, 'SELECT pg_relation_filenode(%s::regclass)', (stale,))
    assert sql(conn, 'SELECT dm_pvt_test.rat_offset(%s::regclass,0)', (stale,)) is not None
    subprocess.run([args.build_dir/'evict_page_test', '19876', meta['tenant_id'], meta['timeline_id'],
                    str(db), str(filenode), '0'], check=True, timeout=60)
    wait_for_rat(conn)
    assert sql(conn, 'SELECT dm_pvt_test.rat_offset(%s::regclass,0)', (stale,)) is None
    seed(conn, stale_initial, rel=stale)
    assert sql(conn, 'SELECT dm_pvt_test.rat_offset(%s::regclass,0)', (stale,)) is not None
    with closing(connect(args.endpoint)) as read:
        before = stats(read)
        assert page(read, 0, rel=stale) == stale_expected
        assert sql(read, f'SELECT i FROM {stale}') == 2
        after = stats(read)
        assert after['version_misses'] > before['version_misses']
        assert after['storage_hits'] > before['storage_hits']
        assert after['replay_records'] == before['replay_records']
    print('GC_EVICT_REINSERT_PASSED: remote slot reused, RAT removed/rebuilt, '
          'reinserted stale page rejected; SQL returned 2', flush=True)
    seed(conn, base, rel=hot)
    before = stats(conn)
    assert page(conn, 0, rel=hot) == expected
    assert stats(conn)['replay_records'] == before['replay_records'] + len(history[38:])
    assert number(sql(conn, 'SELECT dm_pvt_test.pending_start(%s::regclass,0)', (hot,))) == history[38]
    # Compact to the head, append into recycled continuations, retain only
    # the summary, then append another real WAL record to that same key.
    for keep in (12, 1):
        sql(conn, 'SELECT dm_pvt_test.gc(%s)', (lsn_text(history[-keep]),))
        assert versions(conn, tag, 0, lo, hi) == history[-keep:]
    for _ in range(32):
        sql(conn, 'SELECT dm_pvt_test.generic_update(%s::regclass)', (hot,))
    end = sql(conn, 'SELECT pg_current_wal_insert_lsn()')
    starts = versions(conn, tag, 0, lo, end)
    assert starts[0] == history[-1] and len(starts) == 33
    sql(conn, 'SELECT dm_pvt_test.gc(%s)', (end,))
    assert not versions(conn, tag, 0, lo, end)
    assert versions(conn, tag, -1, before_create, end) == incarnation[-1:]
    # Even with the page's entire history retired, an image at the
    # relation creation record's start cannot belong to this incarnation.
    wanted = page(conn, 0, end, rel=hot)
    prior = bytearray(wanted)
    struct.pack_into('=II', prior, 0, incarnation[-1] >> 32, incarnation[-1] & 0xffffffff)
    seed(conn, bytes(prior), rel=hot)
    before = stats(conn)
    assert page(conn, 0, rel=hot) == wanted
    assert stats(conn)['version_misses'] > before['version_misses']
    inserted_at = time.monotonic()
    sql(conn, 'SELECT dm_pvt_test.generic_update(%s::regclass)', (hot,))
    last = sql(conn, 'SELECT pg_current_wal_insert_lsn()')
    assert len(versions(conn, tag, 0, end, last)) == 1
    print('PVT GC passed: replay below cutoff, stale-page rejection, creation marker and summary retained', flush=True)
    # The standalone GC fixture has one compute. Once its dirty pages have
    # flushed, its real worker and memory node can advance beyond this record.
    sql(conn, 'CHECKPOINT')
    for _ in range(gc_wait_iterations):
        if not versions(conn, tag, 0, end, last):
            retained_seconds = time.monotonic() - inserted_at
            assert retained_seconds >= min_age_ms / 1000, (retained_seconds, min_age_ms)
            break
        time.sleep(.25)
    else:
        raise AssertionError('automatic GC did not reclaim the last WAL record')
    print(f'Automatic GC reclaimed the last update after {retained_seconds:.1f}s '
          f'(minimum {min_age_ms / 1000:g}s), following CHECKPOINT', flush=True)

    def pending():
        return number(sql(conn, 'SELECT dm_pvt_test.pending_start(%s::regclass,0)', (hot,)))

    def update():
        sql(conn, 'SELECT dm_pvt_test.generic_update(%s::regclass)', (hot,))

    # Give the real GC worker a flushed record to retire while 32 later
    # updates on the same resident buffer must all remain replayable.
    assert pending() == 0
    update()
    between = sql(conn, 'SELECT pg_current_wal_insert_lsn()')
    witness = versions(conn, tag, 0, last, between)
    assert len(witness) == 1 and pending() == witness[0]
    sql(conn, 'SELECT dm_pvt_test.seed(%s::regclass,0,0,NULL)', (hot,))
    assert pending() == 0
    update()
    first = pending()
    for _ in range(31):
        update()
    upper = sql(conn, 'SELECT pg_current_wal_insert_lsn()')
    unflushed = versions(conn, tag, 0, between, upper)
    assert len(unflushed) == 32 and first == pending() == unflushed[0]
    high, low = struct.unpack_from('=II', page(conn, 0, rel=hot))
    assert (high << 32 | low) > unflushed[-1]
    for _ in range(gc_wait_iterations):
        if not versions(conn, tag, 0, last, between):
            break
        time.sleep(.25)
    else:
        raise AssertionError('periodic GC did not retire the flushed witness')
    assert pending() == first and versions(conn, tag, 0, between, upper) == unflushed
    flushed_at = time.monotonic()
    sql(conn, 'CHECKPOINT')
    assert pending() == 0
    print(f'Periodic GC retired {lsn_text(witness[0])} and retained all 32 unflushed updates, '
          f'first={lsn_text(first)}, pd_lsn={lsn_text(high << 32 | low)}; CHECKPOINT cleared the slot', flush=True)

    # These records already aged while dirty. The full retention interval
    # must also elapse after their writeback constraints have been released.
    for _ in range(gc_wait_iterations):
        remaining = versions(conn, tag, 0, between, upper)
        if remaining != unflushed:
            retained_after_flush = time.monotonic() - flushed_at
            assert retained_after_flush >= min_age_ms / 1000, (retained_after_flush, min_age_ms)
        if not remaining:
            break
        time.sleep(.25)
    else:
        raise AssertionError('automatic GC did not retire records after the writeback grace period')
    print(f'Aged dirty WAL retained for {retained_after_flush:.1f}s after CHECKPOINT '
          f'(minimum {min_age_ms / 1000:g}s)', flush=True)

    check_standby_pending(conn)

    # Use a fresh backend with no existing QP after the node stops. A failed
    # DM send must allow PG to release the buffer without pinning GC forever.
    stale_after_failure = page(conn, 0, rel=hot)
    update()
    next_first = pending()
    assert next_first >= number(upper) and next_first > first
    failure_end = sql(conn, 'SELECT pg_current_wal_insert_lsn()')
    wanted = page(conn, 0, failure_end, rel=hot)
    server.terminate()
    server.wait(5)
    with closing(connect(args.endpoint)) as other:
        sql(other, 'SELECT dm_pvt_test.seed(%s::regclass,0,0,NULL)', (hot,))
    assert pending() == 0
    assert versions(conn, tag, 0, lsn_text(next_first), failure_end) == [next_first]
    sql(conn, 'SELECT dm_pvt_test.gc(%s)', (failure_end,))
    assert not versions(conn, tag, 0, lsn_text(next_first), failure_end)

    with ExitStack() as restart:
        recovered = subprocess.Popen([args.build_dir/'neon-dm-memory-server', '19876', '8192', 'mlx5_0'])
        restart.callback(recovered.wait, 5)
        restart.callback(recovered.terminate)
        wait_for_rat(conn)
        seed(conn, stale_after_failure, rel=hot)
        before = stats(conn)
        assert page(conn, 0, rel=hot) == wanted
        after = stats(conn)
        assert after['version_misses'] > before['version_misses']
        assert after['storage_hits'] > before['storage_hits']
        assert after['replay_records'] == before['replay_records']
        # Once communication recovers, ordinary periodic GC can advance past
        # the failed send and a subsequent successful write.
        update()
        recovered_end = sql(conn, 'SELECT pg_current_wal_insert_lsn()')
        assert versions(conn, tag, 0, failure_end, recovered_end)
        sql(conn, 'CHECKPOINT')
        for _ in range(gc_wait_iterations):
            if not versions(conn, tag, 0, failure_end, recovered_end):
                break
            time.sleep(.25)
        else:
            raise AssertionError('GC remained pinned after DM reconnected')
    print('Failed send released its buffer; stale page fell back after GC; periodic GC resumed on reconnect', flush=True)


def check_recovery():
    conn = connect(args.endpoint)
    try:
        sql(conn, 'DROP SCHEMA IF EXISTS dm_pvt_test CASCADE')
        sql(conn, 'CREATE SCHEMA dm_pvt_test')
        for name, sig, ret, lib, symbol in [
            ('page','oid,int,int,pg_lsn','bytea',args.build_dir/'pvt_replay_test.so','dm_test_page'),
            ('seed','oid,int,int,bytea','void',args.build_dir/'pvt_replay_test.so','dm_test_seed_dm'),
            ('stats','','text','$libdir/neon','neon_dm_stats'),
            ('gc','pg_lsn','void',args.build_dir/'pvt_replay_test.so','dm_test_gc'),
            ('request_rat_sync','','void',args.build_dir/'pvt_replay_test.so','dm_test_request_rat_sync'),
            ('recovery_start','','pg_lsn',args.build_dir/'pvt_replay_test.so','dm_test_recovery_start'),
            ('save','','bool','$libdir/neon','neon_dm_pvt_checkpoint')]:
            sql(conn, f'CREATE FUNCTION dm_pvt_test.{name}({sig}) RETURNS {ret} AS %s,%s LANGUAGE C',
                (str(lib), symbol))
        for rel in ('cold', 'hot', 'tail'):
            sql(conn, f'CREATE TABLE dm_pvt_test.{rel}(i int) WITH (autovacuum_enabled=false)')
            sql(conn, f'INSERT INTO dm_pvt_test.{rel} VALUES(1)')
        lo = sql(conn, 'SELECT pg_current_wal_insert_lsn()')
        cold = page(conn, 0, lo, rel='dm_pvt_test.cold')
        hot = page(conn, 0, lo, rel='dm_pvt_test.hot')
        sql(conn, 'UPDATE dm_pvt_test.hot SET i=2')
        end = sql(conn, 'SELECT pg_current_wal_insert_lsn()')
        sql(conn, 'SELECT dm_pvt_test.gc(%s)', (end,))
        assert sql(conn, 'SELECT dm_pvt_test.save()')
        # This update is absent from the checkpoint and its WAL will not be
        # in the new compute's PGDATA. Recovery must fetch it from Safekeeper.
        sql(conn, 'UPDATE dm_pvt_test.tail SET i=2')
        end = sql(conn, 'SELECT pg_current_wal_insert_lsn()')
        sql(conn, 'SELECT dm_pvt_test.gc(%s)', (end,))
        sql(conn, 'CHECKPOINT')
        conn.close()
        run('endpoint', 'stop', args.endpoint)
        run('endpoint', 'start', args.endpoint)
        conn = connect(args.endpoint)
        for _ in range(300):
            if sql(conn, 'SELECT dm_pvt_test.recovery_start()') == '0/0': break
            time.sleep(.1)
        else: raise AssertionError('primary recovery did not finish')
        seed(conn, cold, rel='dm_pvt_test.cold')
        before = stats(conn)
        assert page(conn, 0, rel='dm_pvt_test.cold') == cold
        assert stats(conn)['hits'] > before['hits']
        seed(conn, hot, rel='dm_pvt_test.hot')
        before = stats(conn)
        assert sql(conn, 'SELECT i FROM dm_pvt_test.hot') == 2
        assert stats(conn)['version_misses'] > before['version_misses']
        assert stats(conn)['storage_hits'] > before['storage_hits']
        assert sql(conn, 'SELECT i FROM dm_pvt_test.tail') == 2
        # Load the same identity checkpoint in a secondary whose PGDATA is
        # recreated too. Its remote reader uses primary_conninfo.
        run('endpoint', 'stop', args.endpoint)
        primary_pvt = Path(recovery_directory) / args.endpoint
        secondary_pvt = Path(recovery_directory) / args.secondary
        secondary_pvt.mkdir()
        for file in primary_pvt.glob('*.pvt'):
            (secondary_pvt/file.name).write_bytes(file.read_bytes())
        run('endpoint', 'start', args.endpoint)
        conn.close()
        conn = connect(args.endpoint)
        run('endpoint', 'start', args.secondary)
        with closing(connect(args.secondary)) as standby:
            for _ in range(300):
                if sql(standby, 'SELECT dm_pvt_test.recovery_start()') == '0/0': break
                time.sleep(.1)
            else: raise AssertionError('secondary recovery did not finish')
            seed(conn, cold, rel='dm_pvt_test.cold')
            wait_for_rat(standby)
            before = stats(standby)
            assert page(standby, 0, rel='dm_pvt_test.cold') == cold
            assert stats(standby)['hits'] > before['hits']
        run('endpoint', 'stop', args.secondary)
        print('PVT_RECOVERY_E2E_PASSED: primary/secondary remote WAL rebuild, old page hit, stale summary rejected',
              flush=True)
    finally:
        conn.close()


def exercise():
    if args.pvt_recovery_only:
        check_recovery()
        return
    with ExitStack() as stack:
        conn = stack.enter_context(closing(connect(args.endpoint)))
        sql(conn, 'DROP SCHEMA IF EXISTS dm_pvt_test CASCADE')
        sql(conn, 'CREATE SCHEMA dm_pvt_test')
        stack.callback(sql, conn, 'DROP SCHEMA dm_pvt_test CASCADE')
        for name, sig, ret, lib, symbol in [
            ('page','oid,int,int,pg_lsn','bytea',args.build_dir/'pvt_replay_test.so','dm_test_page'),
            ('seed','oid,int,int,bytea','void',args.build_dir/'pvt_replay_test.so','dm_test_seed_dm'),
            ('history','oid,oid,oid,int,int,pg_lsn,pg_lsn','pg_lsn[]','$libdir/neon','neon_dm_pvt'),
            ('pending_start','oid,int','pg_lsn',args.build_dir/'pvt_replay_test.so','dm_test_pending_start'),
            ('gc','pg_lsn','void',args.build_dir/'pvt_replay_test.so','dm_test_gc'),
            ('rat_offset','oid,int','bigint',args.build_dir/'pvt_replay_test.so','dm_test_rat_offset'),
            ('read_ahead','oid,int,pg_lsn','bool',args.build_dir/'pvt_replay_test.so','dm_test_read_ahead'),
            ('request_rat_sync','','void',args.build_dir/'pvt_replay_test.so','dm_test_request_rat_sync'),
            ('stale_address','oid','void',args.build_dir/'pvt_replay_test.so','dm_test_stale_address'),
            ('remove_item','bytea,int','bytea',args.build_dir/'pvt_replay_test.so','dm_test_remove_item'),
            ('generic_update','oid','void',args.build_dir/'pvt_replay_test.so','dm_test_generic_update'),
            ('page_state','oid,int,int','int',args.build_dir/'buffer_policy_test.so','dm_test_page_state'),
            ('stats','','text','$libdir/neon','neon_dm_stats')]:
            sql(conn, f'CREATE FUNCTION dm_pvt_test.{name}({sig}) RETURNS {ret} AS %s,%s LANGUAGE C',
                (str(lib),symbol))
        if args.pvt_gc_only:
            check_gc(conn)
            return
        if args.lfc_only:
            sql(conn, 'CREATE TABLE dm_pvt_test.partial(i int, s text) WITH (autovacuum_enabled=false)')
            sql(conn, "INSERT INTO dm_pvt_test.partial VALUES (1,'a'),(2,'b')")
            sql(conn, 'CHECKPOINT')
            config = Path(sql(conn, 'SHOW config_file'))
            stack.callback(config.write_text, config.read_text())
            with config.open('a') as out:
                out.write('\nneon.file_cache_size_limit=64MB\n')
            check_lfc_fallback(conn)
            return
        sql(conn,'SELECT pg_switch_wal()')
        sql(conn, 'CREATE TABLE dm_pvt_test.t(i int, s text) WITH (fillfactor=70, autovacuum_enabled=false)')
        sql(conn, "INSERT INTO dm_pvt_test.t VALUES (1,repeat('a',200)), (2,repeat('b',200))")
        run('endpoint','start',args.secondary)
        stack.callback(run,'endpoint','stop',args.secondary,check=False)
        standby = stack.enter_context(closing(connect(args.secondary)))
        check_wal_segments(conn)
        # Keep the requested WAL range on disk. First update after CHECKPOINT
        # gives an FPI, then successive HOT updates are actual page deltas.
        lo = sql(conn,'SELECT pg_current_wal_insert_lsn()')
        base = page(conn,0,lo)
        sql(conn,'CHECKPOINT')
        for i in range(24):
            sql(conn,"UPDATE dm_pvt_test.t SET s=repeat(%s,200) WHERE i=1",(chr(65+i),))
        sql(conn,"INSERT INTO dm_pvt_test.t SELECT i, repeat('c',900) FROM generate_series(3,95)i")
        hi = sql(conn,'SELECT pg_current_wal_flush_lsn()')
        expected = page(conn,0,hi)
        assert base != expected
        with conn.cursor() as cur:
            cur.execute("SELECT 1663, oid,pg_relation_filenode('dm_pvt_test.t') FROM pg_database WHERE datname=current_database()")
            tag=cur.fetchone()
        records=waldump(conn,lo,hi)
        tag_text='/'.join(map(str,tag))
        for block in (0,1):
            wanted=[number(re.search(r'lsn: ([0-9A-F]+/[0-9A-F]+)',line)[1]) for line in records
                    if re.search(r'rel '+tag_text+r' blk '+str(block)+r'\b',line)]
            assert wanted and (block or len(wanted)>16), (block,wanted)
            assert versions(conn,tag,block,lo,hi)==wanted, (block,wanted,versions(conn,tag,block,lo,hi))
            if len(wanted) >= 2:
                first, second = map(lsn_text, wanted[:2])
                assert versions(conn,tag,block,first,second) == [wanted[0]]
            for _ in range(300):
                if sql(standby,'SELECT pg_last_wal_replay_lsn() >= %s::pg_lsn',(hi,)): break
                time.sleep(.05)
            assert versions(standby,tag,block,lo,hi)==wanted, (block,'standby',versions(standby,tag,block,lo,hi),wanted)
        print('PVT primary and standby match pg_waldump for two blocks',flush=True)
        check_standby(conn, standby)
        other_redo(conn,tag)
        gin_delete_redo(conn,tag)
        # Fresh backend excludes any private prefetch of the reference page.
        for attempt in range(2):
            seed(conn,base)
            with closing(connect(args.endpoint)) as read:
                before=stats(read)
                actual=page(read,0)
                after=stats(read)
                assert actual==expected, (attempt,'page mismatch',[(i,a,b) for i,(a,b) in enumerate(zip(actual,expected)) if a!=b][:30])
                assert sql(read,"SELECT dm_pvt_test.page_state('dm_pvt_test.t'::regclass,0,0)")==1
                assert after['replayed']>before['replayed'] and after['replay_records']>=before['replay_records']+24,(before,after)
        # An up-to-date page must hit without redo. A CRC-valid page from
        # beyond the compute's target must be discarded before buffer publication.
        future=bytearray(expected)
        struct.pack_into('=II',future,0,0x7fffffff,0xfffffff8)
        for candidate,is_future in [(expected,False),(bytes(future),True)]:
            seed(conn,candidate)
            with closing(connect(args.endpoint)) as read:
                before=stats(read)
                assert page(read,0)==expected
                after=stats(read)
                assert after['replayed']==before['replayed']
                assert after['version_misses']-before['version_misses']==int(is_future), (before,after)
                assert after['hits']-before['hits']==int(not is_future), (before,after)
        print('Current-version DM hit and future-version storage fallback passed',flush=True)
        # Two HOT updates within one transaction have no intervening commit
        # record. Exercise the case where the old page end IS the next start.
        for attempt in range(3):
            sql(conn,'BEGIN')
            sql(conn,"UPDATE dm_pvt_test.t SET s='adjacent A' WHERE i=1")
            cut=sql(conn,'SELECT pg_current_wal_insert_lsn()')
            sql(conn,"UPDATE dm_pvt_test.t SET s='adjacent B' WHERE i=1")
            end=sql(conn,'SELECT pg_current_wal_insert_lsn()')
            sql(conn,'COMMIT')
            if versions(conn,tag,0,cut,end)==[number(cut)]:
                break
        else:
            raise AssertionError('could not generate adjacent heap WAL records')
        old=page(conn,0,cut)
        high,low=struct.unpack_from('=II',old)
        assert (high << 32 | low) == number(cut)
        wanted=page(conn,0,end)
        seed(conn,old)
        with closing(connect(args.endpoint)) as read:
            before=stats(read)
            actual=page(read,0)
            after=stats(read)
            assert actual==wanted, (cut,end,struct.unpack_from('=II',wanted),struct.unpack_from('=II',actual),
                waldump(conn,cut,end), before,after,
                [(i,a,b) for i,(a,b) in enumerate(zip(actual,wanted)) if a!=b][:32])
            assert after['replay_records']==before['replay_records']+1
        print('Adjacent WAL end/start boundary: exactly one heap record replayed',flush=True)
        # Seed a CRC-valid test image whose second tuple is absent. The
        # update to tuple 1 can run before the second update rejects the base.
        rel='dm_pvt_test.partial'
        sql(conn,'CREATE TABLE dm_pvt_test.partial(i int, s text) WITH (autovacuum_enabled=false)')
        sql(conn,"INSERT INTO dm_pvt_test.partial VALUES (1,'a'),(2,'b')")
        low=sql(conn,'SELECT pg_current_wal_flush_lsn()')
        raw=page(conn,0,low,rel=rel)
        damaged=bytes(sql(conn,'SELECT dm_pvt_test.remove_item(%s,2)',(raw,)))
        sql(conn,"UPDATE dm_pvt_test.partial SET s='first' WHERE i=1")
        sql(conn,"UPDATE dm_pvt_test.partial SET s='second' WHERE i=2")
        high=sql(conn,'SELECT pg_current_wal_flush_lsn()')
        updates=[line for line in waldump(conn,low,high) if 'HOT_UPDATE' in line]
        assert len(updates)==2 and all('FPW' not in line for line in updates), updates
        wanted=page(conn,0,high,rel=rel)
        seed(conn,damaged,rel=rel)
        with closing(connect(args.endpoint)) as read:
            before=stats(read)
            try:
                page(read,0,rel=rel)
            except psycopg2.InternalError as error:
                assert error.pgcode == 'XX000', error
            else:
                raise AssertionError('damaged base did not report a redo error')
            after=stats(read)
            assert after['replayed']==before['replayed']
        seed(conn,wanted,rel=rel)
        with closing(connect(args.endpoint)) as read:
            assert page(read,0,rel=rel)==wanted
        print('Damaged base reports a redo error; next read with a valid page succeeds',flush=True)
        # Force a multi-block B-tree split and replay a leaf whose sibling
        # is also referenced in WAL. Compare this leaf with the storage oracle.
        sql(conn,'CREATE INDEX t_i ON dm_pvt_test.t(i)')
        idx='dm_pvt_test.t_i'
        idx_lo=sql(conn,'SELECT pg_current_wal_flush_lsn()')
        leaf_base=page(conn,1,idx_lo,rel=idx)
        sql(conn,"INSERT INTO dm_pvt_test.t SELECT i,'x' FROM generate_series(100,1800)i")
        idx_hi=sql(conn,'SELECT pg_current_wal_flush_lsn()')
        leaf_wanted=page(conn,1,idx_hi,rel=idx)
        idx_tag=(*tag[:2],sql(conn,"SELECT pg_relation_filenode('dm_pvt_test.t_i')"))
        index_wal=waldump(conn,idx_lo,idx_hi)
        tag_text='/'.join(map(str,idx_tag))
        split=[line for line in index_wal if 'SPLIT_' in line and 'blkref #1:' in line and tag_text in line]
        assert split, 'no multi-block split record'
        for match in re.finditer(r'rel '+tag_text+r' blk (\d+)',split[0]):
            block=int(match[1])
            at=number(re.search(r'lsn: ([0-9A-F]+/[0-9A-F]+)',split[0])[1])
            assert at in versions(conn,idx_tag,block,idx_lo,idx_hi)
        seed(conn,leaf_base,block=1,rel=idx)
        with closing(connect(args.endpoint)) as read:
            before=json.loads(sql(read,'SELECT dm_pvt_test.stats()'))
            actual=page(read,1,rel=idx)
            after=json.loads(sql(read,'SELECT dm_pvt_test.stats()'))
            assert actual==leaf_wanted and after['replayed']>before['replayed'], ('btree leaf',before,after)
        print('PVT multi-block split and B-tree leaf replay passed',flush=True)
        # Verify that a heap update indexes its implicit VM clear.
        sql(conn,'VACUUM FREEZE dm_pvt_test.t')
        vm_lo=sql(conn,'SELECT pg_current_wal_flush_lsn()')
        vm_base=page(conn,0,vm_lo,2)
        sql(conn,"UPDATE dm_pvt_test.t SET s='vm clear' WHERE i=1")
        vm_hi=sql(conn,'SELECT pg_current_wal_flush_lsn()')
        vm_starts=versions(conn,tag,0,vm_lo,vm_hi,2)
        update_wal=waldump(conn,vm_lo,vm_hi)
        implicit=[number(re.search(r'lsn: ([0-9A-F]+/[0-9A-F]+)',line)[1]) for line in update_wal
                  if 'UPDATE' in line and '/'.join(map(str,tag)) in line and 'blk 0' in line]
        assert implicit and set(implicit)<=set(vm_starts), (vm_starts,implicit)
        vm_expected=page(conn,0,vm_hi,2)
        assert vm_expected != vm_base
        # The normal Neon VM writeback may emit an additional FPI. Compare
        # with a fresh storage image after flushing and seeding.
        seed(conn,vm_base,fork=2)
        vm_expected=page(conn,0,sql(conn,'SELECT pg_current_wal_insert_lsn()'),2)
        with closing(connect(args.endpoint)) as read:
            before=json.loads(sql(read,'SELECT dm_pvt_test.stats()'))
            assert page(read,0,fork=2)==vm_expected, 'VM replay differs'
            assert json.loads(sql(read,'SELECT dm_pvt_test.stats()'))['replayed']>before['replayed']
        print('PVT implicit visibility-map clear passed',flush=True)
        # VACUUM sets the cleared bits again. Select a real VISIBLE delta so
        # an FPI cannot mask the redo decision for this record.
        lo = sql(conn, 'SELECT pg_current_wal_insert_lsn()')
        sql(conn, 'VACUUM FREEZE dm_pvt_test.t')
        hi = sql(conn, 'SELECT pg_current_wal_insert_lsn()')
        wanted = page(conn, 0, hi, fork=2)
        vm_ref = 'blkref #0: rel ' + '/'.join(map(str, tag)) + ' fork vm blk 0'
        deltas = [line for line in waldump(conn, lo, hi)
                  if 'desc: VISIBLE' in line and vm_ref in line and vm_ref + ' FPW' not in line]
        assert deltas, 'expected a VM set delta'
        start = re.search(r'lsn: ([0-9A-F]+/[0-9A-F]+)', deltas[-1])[1]
        old = page(conn, 0, start, fork=2)
        assert old[8:] != wanted[8:], 'VACUUM did not change VM page contents'
        # The second fixture exposes PG14's no-op case: the desired bits are
        # already set, so the VM page LSN stays behind the record end.
        for image, should_replay in ((old, True), (old[:8] + wanted[8:], False)):
            seed(conn, image, fork=2)
            current = page(conn, 0, sql(conn, 'SELECT pg_current_wal_insert_lsn()'), fork=2)
            with closing(connect(args.endpoint)) as read:
                before = stats(read)
                assert page(read, 0, fork=2) == current
                after = stats(read)
                if should_replay:
                    assert after['replayed'] > before['replayed']
                else:
                    assert after['replayed'] == before['replayed']
                    assert after['version_misses'] > before['version_misses']
        print('VM set delta matches Page Server; already-set bits take storage fallback', flush=True)
        opcode_redo(conn, tag[:2])
        # Enable the primary's LFC after checking the Page Server fallback paths.
        config = Path(sql(conn, 'SHOW config_file'))
        stack.callback(config.write_text, config.read_text())
        with config.open('a') as out:
            out.write('\nneon.file_cache_size_limit=64MB\n')
        check_lfc_fallback(conn)
        print('PVT_REPLAY_E2E_PASSED: same stale RDMA page replayed twice, byte-identical to GetPage@LSN',flush=True)

with ExitStack() as stack:
    recovery_directory = stack.enter_context(tempfile.TemporaryDirectory(prefix='dm-recovery-e2e-'))
    for name in (args.endpoint,args.secondary):
        cfg=directory(name)/'postgresql.conf'
        original=cfg.read_text()
        stack.callback(cfg.write_text,original)
        max_lfc = '64MB' if name == args.endpoint else '0'
        wal_settings = '\nwal_keep_size=0\n' if name == args.endpoint else '\nneon_test_evict=on\n'
        if args.pvt_gc_only:
            wal_settings += '\nneon.dm_pvt_gc=on\nneon_test_evict=off\n'
        if args.pvt_recovery_only:
            wal_settings += f"\nneon.dm_pvt_directory='{recovery_directory}/{name}'\nneon.dm_pvt_checkpoint_interval=0\n"
        cfg.write_text(original+wal_settings+f"\nneon.dm_nodes='127.0.0.1:19876'\nneon.dm_device='mlx5_0'\nneon.dm_covering=on\nneon.max_file_cache_size={max_lfc}\nneon.file_cache_size_limit=0\nbgwriter_lru_maxpages=0\neffective_io_concurrency=0\nmaintenance_io_concurrency=0\n")
    server=subprocess.Popen([args.build_dir/'neon-dm-memory-server','19876','8192','mlx5_0'])
    stack.callback(server.wait,5)
    stack.callback(server.terminate)
    stack.callback(run,'stop',check=False)
    run('start')
    run('endpoint','start',args.endpoint)
    exercise()
