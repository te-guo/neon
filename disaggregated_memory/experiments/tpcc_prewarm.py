"""Warm all permanent tables and indexes in a TPC-C schema through shared buffers."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import subprocess


RELATIONS_SQL = """
WITH tables AS (
    SELECT c.oid, c.reltoastrelid
    FROM pg_class c
    JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname = :'schema'
      AND c.relkind IN ('r', 'm')
      AND c.relpersistence = 'p'
), data_relations AS (
    SELECT oid FROM tables
    UNION
    SELECT reltoastrelid FROM tables WHERE reltoastrelid <> 0
), relations AS (
    SELECT oid FROM data_relations
    UNION
    SELECT indexrelid FROM pg_index WHERE indrelid IN (SELECT oid FROM data_relations)
)
SELECT oid, pg_relation_size(oid)
FROM relations
WHERE pg_relation_size(oid) > 0
ORDER BY pg_relation_size(oid) DESC, oid;
"""


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--pg-bin', type=Path, required=True)
    parser.add_argument('--host', default='127.0.0.1')
    parser.add_argument('--port', type=int, required=True)
    parser.add_argument('--database', default='postgres')
    parser.add_argument('--user', default='cloud_admin')
    parser.add_argument('--schema', default='public')
    parser.add_argument('--threads', type=int, default=64)
    args = parser.parse_args()

    command = [
        str(args.pg_bin / 'psql'), '-XAtq', '-v', 'ON_ERROR_STOP=1',
        '-h', args.host, '-p', str(args.port), '-U', args.user, '-d', args.database,
    ]

    def query(sql, *variables):
        return subprocess.check_output(
            [*command, *variables], input=sql, text=True,
        ).strip()

    if query("SELECT EXISTS (SELECT FROM pg_extension WHERE extname = 'pg_prewarm');") != 't':
        raise RuntimeError('Create the pg_prewarm extension during TPC-C data preparation')

    relations = []
    for line in query(RELATIONS_SQL, '-v', f'schema={args.schema}').splitlines():
        relation, size = map(int, line.split('|'))
        relations.append((relation, size))

    print(f'Prewarming {len(relations)} relations, {sum(size for _, size in relations) / 2**30:.2f} GiB',
          flush=True)

    def prewarm(relation):
        oid, _ = relation
        output = query(f"BEGIN READ ONLY; SELECT pg_prewarm({oid}::regclass, 'buffer'); COMMIT;")
        blocks = int(output)
        print(f'Relation {oid}: warmed {blocks} blocks', flush=True)
        return blocks

    with ThreadPoolExecutor(max_workers=args.threads) as executor:
        total = sum(executor.map(prewarm, relations))

    print(f'Prewarmed {total} blocks ({total * 8192 / 2**30:.2f} GiB)', flush=True)


if __name__ == '__main__':
    main()
