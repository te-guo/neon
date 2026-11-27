"""Run the PVT GC module in an isolated native PG14 instance."""
import argparse
import shutil
import subprocess
import tempfile
from pathlib import Path

parser = argparse.ArgumentParser()
parser.add_argument('--pg-bin', type=Path, required=True)
parser.add_argument('--postgres', type=Path, required=True)
parser.add_argument('--build-dir', type=Path, required=True)
args = parser.parse_args()
base = Path(tempfile.mkdtemp(prefix='pvt-gc-test-'))
data = base / 'data'


def run(*command):
    result = subprocess.run([str(arg) for arg in command], text=True,
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=60)
    print(result.stdout, end='', flush=True)
    result.check_returncode()


passed = False
try:
    run(args.pg_bin / 'initdb', '-D', data, '-U', 'dm_test', '-A', 'trust', '--no-sync')
    with (data / 'postgresql.conf').open('a') as config:
        config.write(f"\nlisten_addresses=''\nunix_socket_directories='{base}'\nshared_buffers=16MB\n")
    run(args.pg_bin / 'pg_ctl', '-D', data, '-p', args.postgres.resolve(),
        '-l', base / 'postgres.log', '-w', 'start')
    module = (args.build_dir / 'pvt_gc_test.so').resolve()
    run(args.pg_bin / 'psql', '-XAt', '-v', 'ON_ERROR_STOP=1',
        '-h', base, '-U', 'dm_test', '-d', 'postgres', '-c',
        f"CREATE FUNCTION dm_pvt_gc_test() RETURNS bool AS '{module}', "
        "'dm_pvt_gc_test' LANGUAGE C; SELECT dm_pvt_gc_test();")
    passed = True
    print('PVT_GC_TEST_PASSED', flush=True)
finally:
    if (data / 'postmaster.pid').exists():
        run(args.pg_bin / 'pg_ctl', '-D', data, '-m', 'immediate', '-w', 'stop')
    if passed:
        shutil.rmtree(base)
    else:
        print(f'Test artifacts retained at {base}', flush=True)
        if (base / 'postgres.log').exists():
            print((base / 'postgres.log').read_text(), flush=True)
