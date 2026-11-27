"""Exercise GC reporting while real RDMA memory nodes stop and rejoin."""
import argparse
import os
from pathlib import Path
import selectors
import subprocess
import time

parser = argparse.ArgumentParser()
parser.add_argument('--build-dir', type=Path, required=True)
parser.add_argument('--base-port', type=int, default=19875)
args = parser.parse_args()
servers = {}
client = None


def start_node(index):
    server = subprocess.Popen([args.build_dir / 'neon-dm-memory-server',
                               str(args.base_port + index), '128', 'mlx5_0'])
    servers[index] = server
    time.sleep(.3)
    assert server.poll() is None, f'Memory node {index} failed to start'


def stop_node(index):
    server = servers[index]
    server.terminate()
    server.wait(timeout=10)
    del servers[index]


try:
    start_node(0)
    start_node(1)
    client = subprocess.Popen([args.build_dir / 'rdma_test', str(args.base_port),
                               str(args.base_port + 1)], stdin=subprocess.PIPE,
                              stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    pending = b''
    steps = []
    with selectors.DefaultSelector() as selector:
        selector.register(client.stdout, selectors.EVENT_READ)
        while True:
            assert selector.select(timeout=60), 'RDMA test did not make progress'
            chunk = os.read(client.stdout.fileno(), 65536)
            if not chunk:
                break
            pending += chunk
            while b'\n' in pending:
                line, pending = pending.split(b'\n', 1)
                output = line.decode()
                print(output, flush=True)
                if output == 'GC_STOP_FIRST_NODE':
                    stop_node(0)
                elif output == 'GC_RESTART_FIRST_NODE':
                    start_node(0)
                elif output == 'GC_STOP_ALL_NODES':
                    stop_node(0)
                    stop_node(1)
                else:
                    continue
                steps.append(output)
                client.stdin.write(b'\n')
                client.stdin.flush()
    assert client.wait(timeout=10) == 0, 'RDMA test failed'
    assert steps == ['GC_STOP_FIRST_NODE', 'GC_RESTART_FIRST_NODE', 'GC_STOP_ALL_NODES'], steps
    print('RDMA_GC_FAILOVER_TEST_PASSED', flush=True)
finally:
    if client and client.poll() is None:
        client.terminate()
        client.wait(timeout=10)
    for index in list(servers):
        stop_node(index)
