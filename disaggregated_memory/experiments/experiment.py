#!/usr/bin/env python3
"""Render per-host Neon DM launch files and run local Sysbench workloads.

Rendering never invokes another program. Workloads default to printing commands;
only --execute runs psql/sysbench. There is no SSH or cross-host orchestration.
"""
import argparse
import datetime as dt
import fcntl
import json
from pathlib import Path
import re
import shlex
import shutil
import subprocess
import tempfile
import time
import uuid

GIB = 1 << 30
PAGE_BYTES = 8192
SLOT_BYTES = 8248


def pg_value(value):
    if isinstance(value, bool):
        return 'on' if value else 'off'
    if isinstance(value, (int, float)):
        return str(value)
    if any(c in str(value) for c in '\n\r\0'):
        raise ValueError('configuration values must fit on one line')
    return "'" + str(value).replace("'", "''") + "'"


def shell(argv):
    return shlex.join([str(arg) for arg in argv])


def write_script(path, body):
    path.write_text('#!/usr/bin/env bash\nset -euo pipefail\n'
                    'export OTEL_SDK_DISABLED=true\n'
                    'SCRIPT_DIR=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)\n' + body)
    path.chmod(0o755)


def render(config, profile, policy, trial, output, gc=False, dm_gib=None):
    cfg = json.loads(Path(config).read_text())
    p = cfg['profiles'][profile]
    for key in ('tables', 'table_size', 'pvt_slots'):
        if not 1 <= int(p[key]) < (1 << 31) - 1:
            raise ValueError(f'invalid {key}')
    root = Path(cfg['install_root']).expanduser().resolve()
    runtime = Path(cfg['runtime_root']).expanduser().resolve()
    out = Path(output).expanduser().resolve()
    pg = root / 'pg14'
    neon_bin = root / 'cargo-target/release-no-debug'
    identity = f"{cfg['name']}:{profile}"
    tenant = uuid.uuid5(uuid.NAMESPACE_URL, identity + ':tenant').hex
    timeline = uuid.uuid5(uuid.NAMESPACE_URL, identity + ':timeline').hex
    if not re.fullmatch('[A-Za-z0-9_-]+', trial):
        raise ValueError('trial must contain only letters, digits, _ or -')
    template = trial == 'template'
    if template and (policy != 'off' or gc):
        raise ValueError('prepare the template with --policy off --trial template and GC disabled')
    nodes = cfg['memory_nodes']
    if not nodes:
        raise ValueError('configure at least one memory node, including for off/on comparisons')
    total = int(float(p['dm_gib'] if dm_gib is None else dm_gib) * GIB) // PAGE_BYTES
    if total < 128 * len(nodes):
        raise ValueError('each memory node requires at least 128 slots')
    if total >= (1 << 31):
        raise ValueError('memory-node slots exceed the RAT GUC range')
    addresses = ','.join(f"{node['host']}:{node['port']}" for node in nodes)
    out.mkdir(parents=True, exist_ok=True)
    storage = cfg['storage']
    storage_runtime = Path(cfg['storage'].get('runtime_root', cfg['runtime_root'])).expanduser().resolve()
    storage_dir = storage_runtime / profile / 'storage'
    backup_dir = storage_runtime / profile / 'prepared-storage'
    run_id = f'{identity}:{policy}:{trial}'
    init = {
        'pg_distrib_dir': str(root / 'pg_install'), 'neon_distrib_dir': str(neon_bin),
        'default_tenant_id': tenant, 'control_plane_api': 'http://127.0.0.1:1234/upcall/v1/',
        'generate_local_ssl_certs': False,
    }
    toml = ''.join(f'{key} = {json.dumps(value)}\n' for key, value in init.items())
    toml += ('\n[broker]\nlisten_addr = "127.0.0.1:50051"\n'
             '\n[storage_controller]\ntimelines_onto_safekeepers = true\n'
             'timeline_safekeeper_count = 1\n'
             '\n[endpoint_storage]\nlisten_addr = "127.0.0.1:9993"\n')
    toml += '\n[[pageservers]]\n' + ''.join(f'{k} = {json.dumps(v)}\n' for k, v in {
        'id': 1, 'listen_pg_addr': f"0.0.0.0:{storage['pg_port']}",
        # neon_local registers the management API as localhost in metadata.json.
        'listen_http_addr': f"127.0.0.1:{storage['http_port']}",
        'pg_auth_type': 'Trust', 'http_auth_type': 'Trust', 'grpc_auth_type': 'Trust',
        'page_cache_size': storage['page_cache_pages'],
    }.items())
    # Shared-disk occupancy must not evict benchmark layers during a run.
    toml += 'disk_usage_based_eviction = { enabled = false }\n'
    toml += '\n[[safekeepers]]\n' + ''.join(f'{k} = {json.dumps(v)}\n' for k, v in {
        # neon_local's controller registers Safekeepers at 127.0.0.1.
        'id': 1, 'listen_addr': '0.0.0.0', 'pg_port': storage['safekeeper_port'],
        'http_port': storage['safekeeper_http_port'], 'sync': True, 'auth_enabled': False,
    }.items())
    (out / 'storage.init.toml').write_text(toml)
    (out / 'setup.sql').write_text("CREATE EXTENSION IF NOT EXISTS neon;\n"
                                  "CREATE OR REPLACE FUNCTION public.neon_dm_stats() RETURNS text "
                                  "AS '$libdir/neon', 'neon_dm_stats' LANGUAGE C;\n"
                                  "CREATE OR REPLACE FUNCTION public.neon_dm_pvt_checkpoint() RETURNS bool "
                                  "AS '$libdir/neon', 'neon_dm_pvt_checkpoint' LANGUAGE C;\n"
                                  "CREATE OR REPLACE FUNCTION public.neon_dm_pvt_recovery_start() RETURNS pg_lsn "
                                  "AS '$libdir/neon', 'neon_dm_pvt_recovery_start' LANGUAGE C;\n")
    storage_prefix = (f'export NEON_REPO_DIR={shlex.quote(str(storage_dir))}\n'
                      f'export POSTGRES_DISTRIB_DIR={shlex.quote(str(root / "pg_install"))}\n'
                      'export RUST_LOG="${RUST_LOG:-info}"\n')
    cli = shell([neon_bin / 'neon_local'])
    # A physical baseline can contain an older cache setting.
    storage_start = f'''  start)
    sed -i -E 's/^page_cache_size[[:space:]]*=.*/page_cache_size = {int(storage['page_cache_pages'])}/' "$NEON_REPO_DIR/pageserver_1/pageserver.toml"
    exec {cli} start ;;
'''
    storage_commands = ''
    if template:
        storage_commands = f'''  init) mkdir -p -- {shlex.quote(str(storage_dir.parent))}; exec {cli} init --config "$SCRIPT_DIR/storage.init.toml" ;;
  tenant) exec {cli} tenant create --pg-version 14 --tenant-id {tenant} --timeline-id {timeline} ;;
'''
    storage_commands += storage_start
    write_script(out / 'storage.sh', storage_prefix + 'case "${1:-}" in\n' +
                 storage_commands + f'''  stop) exec {cli} stop --mode fast ;;
  *) echo 'usage: storage.sh {"init|tenant|start|stop" if template else "start|stop"}' >&2; exit 2 ;;
esac
''')
    manifest = {'name': cfg['name'], 'profile': profile, 'policy': policy, 'trial': trial,
                'tenant_id': tenant, 'timeline_id': timeline, 'tables': p['tables'], 'table_size': p['table_size'],
                'pvt_slots': p['pvt_slots'], 'pvt_estimated_bytes': (int(p['pvt_slots']) + 1) * 176 + (1 << 18) * 4 + 32,
                'dm_page_bytes': total * PAGE_BYTES, 'dm_slot_array_bytes': total * SLOT_BYTES,
                'gc': gc, 'benchmark': cfg['benchmark'], 'pg_bin': str(pg / 'bin'),
                'install_root': str(root), 'runtime_root': str(runtime), 'storage': storage,
                'storage_dir': str(storage_dir), 'backup_dir': str(backup_dir),
                'template': template, 'run_id': run_id,
                'endpoints': {}, 'memory_nodes': []}
    for role in ('primary', 'secondary'):
        role_dir = runtime / profile / policy / trial / role
        pgdata = role_dir / 'pgdata'
        port = int(p[f'{role}_port'])
        settings = dict(cfg['postgres_settings'])
        settings.setdefault('neon.max_file_cache_size', 0)
        settings.setdefault('neon.file_cache_size_limit', 0)
        settings.update({'listen_addresses': '127.0.0.1', 'port': port,
                         'shared_preload_libraries': 'neon', 'shared_buffers': p['shared_buffers'],
                         'wal_level': 'logical', 'hot_standby': True,
                         'max_wal_senders': 10, 'max_replication_slots': 10, 'wal_sender_timeout': '5s',
                         'neon.dm_nodes': '' if policy == 'off' else addresses,
                         'neon.dm_covering': policy == 'covering', 'neon.dm_pvt_gc': gc,
                         'neon.dm_pvt_gc_min_age': '60s', 'neon.dm_pvt_slots': int(p['pvt_slots']),
                         'neon.dm_pvt_directory': str(role_dir / 'pvt') if template or policy != 'off' else '',
                         'neon.dm_rat_size': max(131072, total)})
        rdma = dict(cfg['rdma'], **cfg[role].get('rdma', {}))
        for key in ('device', 'ib_port', 'gid_index', 'timeout_ms'):
            settings['neon.dm_' + key] = rdma[key]
        if role == 'primary':
            settings.update({'synchronous_standby_names': 'walproposer',
                             'max_replication_write_lag': '15MB', 'max_replication_flush_lag': '10GB'})
        else:
            settings['primary_conninfo'] = (f"host={storage['host']} port={storage['safekeeper_port']} "
                f"options='-c timeline_id={timeline} tenant_id={tenant}' application_name=replica replication=true")
            settings['primary_slot_name'] = f'repl_{timeline}_'
        pgconf = ''.join(f'{key} = {pg_value(value)}\n' for key, value in settings.items())
        spec = {'spec': {'format_version': 1.0, 'cluster': {'roles': [], 'databases': [],
                        'postgresql_conf': pgconf, 'settings': None}, 'skip_pg_catalog_updates': True,
                        'tenant_id': tenant, 'timeline_id': timeline,
                        'endpoint_id': f'{profile}-{policy}-{trial}-{role}',
                        'pageserver_connstring': f"postgres://no_user@{storage['host']}:{storage['pg_port']}",
                        'safekeeper_connstrings': [f"{storage['host']}:{storage['safekeeper_port']}"] if role == 'primary' else [],
                        'safekeepers_generation': 1, 'mode': 'Primary' if role == 'primary' else 'Replica',
                        'suspend_timeout_seconds': -1},
                'compute_ctl_config': {'jwks': {'keys': []}, 'tls': None}}
        (out / f'{role}.json').write_text(json.dumps(spec, indent=2) + '\n')
        http = int(p['http_port_base']) + (0 if role == 'primary' else 2)
        start = [neon_bin / 'compute_ctl', '--dev', '-D', pgdata, '-C',
                 f'postgresql://cloud_admin@127.0.0.1:{port}/postgres', '-b', pg / 'bin/postgres',
                 '--compute-id', spec['spec']['endpoint_id'], '--external-http-port', http,
                 '--internal-http-port', http + 1]
        pgctl = shell([pg / 'bin/pg_ctl', '-D', pgdata])
        restore_pvt = ''
        if not template and policy != 'off':
            pvt_file = role_dir / 'pvt' / f'{tenant}-{timeline}.pvt'
            restore_pvt = f'''    if [[ "${{2:-}}" == --from-template || ! -f {shlex.quote(str(pvt_file))} ]]; then
      cp -- "$SCRIPT_DIR/prepared-pvt/{tenant}-{timeline}.pvt" {shlex.quote(str(pvt_file))}
    fi
'''
        write_script(out / f'{role}.sh', f'''export RUST_LOG="${{RUST_LOG:-info}}"
export LD_LIBRARY_PATH={shlex.quote(str(pg / 'lib'))}:"${{LD_LIBRARY_PATH:-}}"
case "${{1:-start}}" in
  start)
    if {pgctl} status >/dev/null 2>&1; then echo 'compute already running' >&2; exit 1; fi
    mkdir -p -- {shlex.quote(str(role_dir / 'pvt'))}
{restore_pvt}    exec {shell(start)} -c "$SCRIPT_DIR/{role}.json" ;;
  stop) exec {pgctl} -m fast -w stop ;;
  status) exec {pgctl} status ;;
  *) echo 'usage: {role}.sh start [--from-template]|stop|status' >&2; exit 2 ;;
esac
''')
        manifest['endpoints'][role] = {'machine': cfg[role]['host'], 'host': '127.0.0.1', 'port': port,
                                      'pgdata': str(pgdata), 'config': f'{role}.json', 'postgres_settings': settings}
    for i, node in enumerate(nodes):
        slots = total // len(nodes) + (i < total % len(nodes))
        command = [root / 'dm-bin/neon-dm-memory-server', node['port'], slots,
                   node['device'], node['ib_port'], node['gid_index']]
        if cfg['postgres_settings'].get('neon.dm_centralized_rat', False):
            command.append('--centralized-rat')
        write_script(out / f'memory-{i}.sh', 'ulimit -n 4096\nexec ' + shell(command) + '\n')
        manifest['memory_nodes'].append(dict(node, slots=slots, slot_array_bytes=slots * SLOT_BYTES))
    (out / 'manifest.json').write_text(json.dumps(manifest, indent=2) + '\n')
    print(f'Rendered {out}; no services or workload programs were run.')
    print(f"tables={p['tables']} rows/table={p['table_size']} PVT reservation≈{manifest['pvt_estimated_bytes']/GIB:.3f} GiB/DM compute")
    return manifest


INSPECT_SQL = """SELECT json_build_object(
 'version',version(), 'read_only',pg_is_in_recovery(),
 'tenant_id',current_setting('neon.tenant_id'), 'timeline_id',current_setting('neon.timeline_id'),
 'database_bytes',pg_database_size(current_database()),
 'sysbench_tables',(SELECT count(*) FROM pg_tables WHERE schemaname='public' AND tablename ~ '^sbtest[0-9]+$'),
 'sysbench_bytes',(SELECT coalesce(sum(pg_total_relation_size(relid)),0) FROM pg_stat_user_tables WHERE schemaname='public' AND relname ~ '^sbtest[0-9]+$'),
 'lsn',CASE WHEN pg_is_in_recovery() THEN pg_last_wal_replay_lsn() ELSE pg_current_wal_lsn() END,
 'shared_buffers',current_setting('shared_buffers'), 'data_checksums',current_setting('data_checksums'),
 'dm_nodes',current_setting('neon.dm_nodes'), 'dm_covering',current_setting('neon.dm_covering'),
 'dm_centralized_rat',current_setting('neon.dm_centralized_rat',true),
 'dm_pvt_gc',current_setting('neon.dm_pvt_gc'), 'dm_pvt_slots',current_setting('neon.dm_pvt_slots'),
 'pvt_recovery_start',neon_dm_pvt_recovery_start(),
 'dm',neon_dm_stats()::json);"""


def psql_command(manifest, role, query):
    endpoint = manifest['endpoints'][role]
    b = manifest['benchmark']
    return [str(Path(manifest['pg_bin']) / 'psql'), '-XAt', '-v', 'ON_ERROR_STOP=1',
            '-h', endpoint['host'], '-p', str(endpoint['port']), '-U', b['user'], '-d', b['database'], '-c', query]


def sysbench_command(manifest, role, workload, action, seconds, threads, rand_type=None):
    b, endpoint = manifest['benchmark'], manifest['endpoints'][role]
    kind = {'read': 'oltp_read_only', 'write': 'oltp_write_only', 'mixed': 'oltp_read_write'}[workload]
    return [b['sysbench'], '--db-driver=pgsql', f"--pgsql-host={endpoint['host']}",
            f"--pgsql-port={endpoint['port']}", f"--pgsql-db={b['database']}", f"--pgsql-user={b['user']}",
            f"--tables={manifest['tables']}", f"--table-size={manifest['table_size']}",
            f'--threads={threads}', f'--time={seconds}', '--report-interval=1',
            f"--rand-type={rand_type or b['rand_type']}", f"--rand-zipfian-exp={b['zipfian_exp']}",
            f"--rand-seed={b['rand_seed']}", str(Path(b['lua_dir']) / (kind + '.lua')), action]


def metrics(text):
    patterns = {'tps': r'transactions:\s+\d+\s+\(([\d.]+) per sec',
                'qps': r'queries:\s+\d+\s+\(([\d.]+) per sec',
                'latency_avg_ms': r'avg:\s+([\d.]+)', 'latency_p95_ms': r'95th percentile:\s+([\d.]+)'}
    return {name: float(match[1]) if (match := re.search(pattern, text)) else None
            for name, pattern in patterns.items()}


def dataset_identity(manifest):
    return {key: manifest[key] for key in ('name', 'profile', 'tenant_id', 'timeline_id', 'tables', 'table_size')}


def check_storage_stopped(directory):
    if directory.is_symlink():
        raise ValueError(f'expected a real storage directory: {directory}')
    for pidfile in directory.rglob('*.pid'):
        if pidfile.name == 'postmaster.pid':
            raise ValueError(f'PostgreSQL must be stopped before copying storage: {pidfile}')
        with pidfile.open('rb') as f:
            try:
                fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise ValueError(f'storage service still running: {pidfile}') from None


def storage_files(args):
    """Copy the complete stopped Neon storage environment on its own machine."""
    bundle = Path(args.bundle).expanduser().resolve()
    manifest = json.loads((bundle / 'manifest.json').read_text())
    live = Path(manifest['storage_dir'])
    backup = Path(manifest['backup_dir'])
    saving = args.action == 'backup'
    if saving != manifest['template']:
        raise ValueError('backup uses the template bundle; restore uses a trial bundle')
    source, destination = (live, backup) if saving else (backup, live)
    print(f'{args.action}: {source} -> {destination}; execute={args.execute}')
    print('Copy all files with cp -a --reflink=auto, then publish the complete directory.')
    if not args.execute:
        return
    if not (source / 'config').is_file():
        raise ValueError(f'missing Neon storage environment: {source}')
    if saving and backup.exists():
        raise ValueError(f'prepared copy already exists: {backup}')
    check_storage_stopped(live)
    check_storage_stopped(source)
    prepared = json.loads(((bundle if saving else backup) / 'prepared.json').read_text())
    pvt_source = (bundle if saving else backup) / 'prepared-pvt'
    if not (pvt_source / f"{manifest['tenant_id']}-{manifest['timeline_id']}.pvt").is_file():
        raise ValueError('copy prepared-pvt with prepared.json from the template compute first')
    if prepared['dataset'] != dataset_identity(manifest):
        raise ValueError('prepared dataset identity differs from this bundle')
    # Stage a complete independent copy before replacing the working directory.
    with tempfile.TemporaryDirectory(prefix='.storage-copy-', dir=destination.parent) as temp:
        stage = Path(temp) / 'storage'
        subprocess.run(['cp', '-a', '--reflink=auto', str(source), str(stage)], check=True)
        (stage / 'prepared.json').write_text(json.dumps(prepared, indent=2) + '\n')
        if saving:
            shutil.copytree(pvt_source, stage / 'prepared-pvt', dirs_exist_ok=True)
        if not saving:
            shutil.copytree(pvt_source, bundle / 'prepared-pvt', dirs_exist_ok=True)
        previous = destination.with_name(destination.name + '.previous-' + uuid.uuid4().hex)
        if destination.exists():
            destination.rename(previous)
        try:
            stage.rename(destination)
        except BaseException:
            if previous.exists() and not destination.exists():
                previous.rename(destination)
            raise
        if previous.exists():
            shutil.rmtree(previous)
    print(f'{args.action.upper()}_COMPLETED {destination}')


def workload(args):
    bundle = Path(args.bundle).expanduser().resolve()
    manifest = json.loads((bundle / 'manifest.json').read_text())
    if args.action == 'prepare' and not manifest['template']:
        raise ValueError('prepare only the template bundle; restore its storage for each trial')
    if args.action == 'run' and manifest['template']:
        raise ValueError('run a trial restored from the prepared storage')
    b = manifest['benchmark']
    rounds = [('read', args.read), ('write', args.write), ('mixed', args.mixed)]
    if args.action == 'run' and not any(n for _, n in rounds):
        rounds = [('read', b['rounds'])]
    if any(n < 0 for _, n in rounds):
        raise ValueError('round counts cannot be negative')
    if args.role == 'secondary' and (args.action == 'prepare' or any(n for kind, n in rounds if kind != 'read')):
        raise ValueError('prepare and write workloads must run on the primary')
    prewarm = b['prewarm_seconds'] if args.prewarm is None else args.prewarm
    duration = b['seconds'] if args.seconds is None else args.seconds
    threads = b['threads'] if args.threads is None else args.threads
    if prewarm < 0 or duration <= 0 or threads <= 0:
        raise ValueError('duration and threads must be positive; prewarm may be zero')
    commands = []
    if args.action == 'prepare':
        commands.append(('prepare', sysbench_command(manifest, args.role, 'read', 'prepare', 0, b['prepare_threads'])))
    elif args.action == 'run':
        if prewarm:
            commands.append(('prewarm', sysbench_command(manifest, args.role, 'read', 'run', prewarm,
                                                       b['prewarm_threads'], args.rand_type)))
        for kind, n in rounds:
            for i in range(n):
                commands.append((f'{kind}-{i+1:03}', sysbench_command(manifest, args.role, kind, 'run', duration,
                                                                  threads, args.rand_type)))
    print(f"{manifest['profile']} / {manifest['policy']} / {args.role}; execute={args.execute}")
    print('$', shell(psql_command(manifest, args.role, INSPECT_SQL)))
    for label, command in commands:
        print(label, '$', shell(command))
    if not args.execute:
        return
    stamp = dt.datetime.now(dt.timezone.utc).strftime('%Y%m%dT%H%M%SZ')
    result = Path(args.results or bundle / 'results') / f'{stamp}-{args.role}-{args.action}-{uuid.uuid4().hex[:6]}'
    result.mkdir(parents=True)
    (result / 'manifest.json').write_text(json.dumps(manifest, indent=2) + '\n')
    record = {'action': args.action, 'role': args.role, 'commands': commands, 'results': []}

    def inspect(label):
        output = subprocess.check_output(psql_command(manifest, args.role, INSPECT_SQL), text=True)
        data = json.loads(output)
        (result / (label + '.json')).write_text(json.dumps(data, indent=2) + '\n')
        return data

    before = inspect('initial')
    if args.action == 'run' and before['pvt_recovery_start'] != '0/0':
        raise ValueError('PVT recovery is still reading WAL; wait until inspect reports pvt_recovery_start=0/0')
    if (before['tenant_id'], before['timeline_id']) != (manifest['tenant_id'], manifest['timeline_id']):
        raise ValueError('connected to a different tenant or timeline')
    if args.action == 'prepare' and before['sysbench_tables']:
        raise ValueError('sbtest tables already exist; the template only needs to be prepared once')
    if args.action == 'run' and before['sysbench_tables'] != manifest['tables']:
        raise ValueError('prepared table count differs from this profile')
    if before['read_only'] and (args.action == 'prepare' or any(n for kind, n in rounds if kind != 'read')):
        raise ValueError('the actual PostgreSQL target is read-only')
    for label, command in commands:
        start = inspect(label + '-before')
        with (result / (label + '.log')).open('w') as log:
            process = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
            try:
                for line in process.stdout:
                    print(line, end='', flush=True)
                    log.write(line)
                code = process.wait()
            finally:
                if process.poll() is None:
                    process.terminate()
                    try:
                        process.wait(timeout=10)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait()
        end = inspect(label + '-after')
        entry = {'label': label, 'exit_code': code, 'dm_delta': {key: end['dm'][key] - value
                 for key, value in start['dm'].items() if key != 'rat_entries'},
                 **metrics((result / (label + '.log')).read_text())}
        record['results'].append(entry)
        (result / 'results.json').write_text(json.dumps(record, indent=2) + '\n')
        if code:
            raise subprocess.CalledProcessError(code, command)
        if args.action == 'run':
            time.sleep(b['interval_seconds'])
    if args.action == 'prepare':
        subprocess.run(psql_command(manifest, args.role, 'CHECKPOINT'), check=True)
        saved = subprocess.check_output(psql_command(manifest, args.role,
                                                   'SELECT neon_dm_pvt_checkpoint()'), text=True).strip()
        if saved != 't':
            raise ValueError('PVT checkpoint could not be saved')
        prepared_pvt = bundle / 'prepared-pvt'
        prepared_pvt.mkdir(exist_ok=True)
        filename = f"{manifest['tenant_id']}-{manifest['timeline_id']}.pvt"
        directory = manifest['endpoints'][args.role]['postgres_settings']['neon.dm_pvt_directory']
        shutil.copy2(Path(directory) / filename, prepared_pvt / filename)
    final = inspect('final')
    if args.action == 'prepare':
        if final['sysbench_tables'] != manifest['tables']:
            raise ValueError('prepare did not create the expected tables')
        (bundle / 'prepared.json').write_text(json.dumps({
            'dataset': dataset_identity(manifest), 'lsn': final['lsn'],
            'database_bytes': final['database_bytes'], 'sysbench_bytes': final['sysbench_bytes'],
        }, indent=2) + '\n')
    print('EXPERIMENT_COMPLETED', result)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest='action', required=True)
    render_parser = sub.add_parser('render', help='write per-host files; never starts services')
    render_parser.add_argument('--config', required=True)
    render_parser.add_argument('--profile', choices=['3g', '64g'], required=True)
    render_parser.add_argument('--policy', choices=['off', 'noncovering', 'covering'], required=True)
    render_parser.add_argument('--trial', default='r1')
    render_parser.add_argument('--output', required=True)
    render_parser.add_argument('--gc', action='store_true')
    render_parser.add_argument('--dm-gib', type=float)
    for action in ('backup', 'restore'):
        p = sub.add_parser(action, help='copy stopped storage files on the storage machine')
        p.add_argument('--bundle', required=True)
        p.add_argument('--execute', action='store_true')
    for action in ('prepare', 'run', 'inspect'):
        p = sub.add_parser(action)
        p.add_argument('--bundle', required=True)
        p.add_argument('--role', choices=['primary', 'secondary'], default='primary')
        p.add_argument('--execute', action='store_true', help='actually invoke local psql/sysbench')
        p.add_argument('--results')
        p.add_argument('-r', '--read', type=int, default=0)
        p.add_argument('-w', '--write', type=int, default=0)
        p.add_argument('--mixed', type=int, default=0)
        p.add_argument('--prewarm', type=int)
        p.add_argument('--seconds', type=int)
        p.add_argument('--threads', type=int)
        p.add_argument('--rand-type', choices=['zipfian', 'uniform'])
    args = parser.parse_args()
    try:
        if args.action == 'render':
            render(args.config, args.profile, args.policy, args.trial, args.output,
                   args.gc, args.dm_gib)
        elif args.action in ('backup', 'restore'):
            storage_files(args)
        else:
            workload(args)
    except (ValueError, OSError, subprocess.CalledProcessError) as exc:
        parser.exit(1, f'{exc}\n')


if __name__ == '__main__':
    main()
