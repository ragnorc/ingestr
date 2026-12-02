import sys, pyarrow as pa, pyarrow.parquet as pq, numpy as np, datetime as dt
kind, n, out = sys.argv[1], int(sys.argv[2]), sys.argv[3]
off = int(sys.argv[4]) if len(sys.argv) > 4 else 0   # first id
bump = int(sys.argv[5]) if len(sys.argv) > 5 else 0   # seconds added to updated_at
base = dt.datetime(2026,1,1)
ids = np.arange(off, off+n)
ts = pa.array([base + dt.timedelta(seconds=int(i)+bump) for i in ids], pa.timestamp('us'))
if kind == 'contact':
    t = pa.table({'contact_id': pa.array([f'c{i}' for i in ids]),
        'email': pa.array([f'u{i}@example.com' for i in ids]),
        'score': pa.array((ids % 100) / 10.0),
        'tags': pa.array([[f't{i%7}', f't{i%11}'] for i in ids], pa.list_(pa.string())),
        'updated_at': ts})
elif kind == 'account':
    t = pa.table({'account_id': pa.array([f'a{i}' for i in ids]), 'name': pa.array([f'Acct {i}' for i in ids]),
        'tier': pa.array([['free','pro','enterprise'][i%3] for i in ids]), 'updated_at': ts})
elif kind == 'worksat':   # contact i works at account i//10
    t = pa.table({'_from': pa.array([f'c{i}' for i in ids]), '_to': pa.array([f'a{i//10}' for i in ids]),
        'role': pa.array([f'r{i%5}' for i in ids])})
elif kind == 'doc':
    rng = np.random.default_rng(1)
    v = rng.random((n, 8), dtype=np.float32)
    t = pa.table({'doc_id': pa.array([f'd{i}' for i in ids]), 'title': pa.array([f'doc {i}' for i in ids]),
        'embedding': pa.array(list(v), pa.list_(pa.float32())), 'updated_at': ts})
pq.write_table(t, out)
print(out, t.num_rows)
