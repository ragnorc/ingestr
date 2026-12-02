# Evidence for the Omnigraph ingestr connector (beta)

Local `omnigraph-server` built from Omnigraph `main` (v0.17.2, commit 2a84c713), local disk, token auth. The client and the server shared one machine (32 cores).

| File | What it shows |
| --- | --- |
| `ingestr-bench-100k.log`, `ingestr-bench-1m.log`, `ingestr-results-*.json` | Every phase through the real `ingestr` binary, 100k and 1M rows (`bench.py`) |
| `bruin-bench-100k.log`, `bruin-bench-1m.log`, `bruin-results-*.json` | The same phases driven by `bruin run` with an `omnigraph` connection (`bruin_bench.py`, `bruin-pipeline/`) |
| `semantics-demo.txt` | Append, merge, replace, edges, vector, the refusals, lost responses and atomic mode (`demo.sh`) |
| `ingestr-unit-tests.txt`, `ingestr-integration-tests.txt`, `bruin-unit-tests.txt` | Test output |
| `crm.pg` | The schema the tests use |

The 1M run reads back exactly what was written: a full export of the merged Contact table and the incremental extract had zero differing rows against the source.
