"""End-to-end benchmark through the real ingestr binary. usage: bench.py N [label]
Phases: append (account, contact, worksat edge, doc vector), merge 20%, extraction (full + incremental),
replace (edge, leaf node)."""
import sys, os, json, time, subprocess, threading, re, shutil
N = int(sys.argv[1]); label = sys.argv[2] if len(sys.argv) > 2 else str(N)
PY = "/src/ogtest/.venv/bin/python"; ING = "/src/ingestr/bin/ingestr"
D = "omnigraph://127.0.0.1:8080/crm?secure=false&token=tok"
data = f"/src/ogtest/data/{label}"; os.makedirs(data, exist_ok=True)
res = {"n": N, "phases": {}}
rss = {"peak": 0, "stop": False}
def sample():
    pid = open("/tmp/server.pid").read().strip()
    while not rss["stop"]:
        try:
            for ln in open(f"/proc/{pid}/status"):
                if ln.startswith("VmRSS"): rss["peak"] = max(rss["peak"], int(ln.split()[1]) // 1024)
        except OSError: pass
        time.sleep(0.1)
def gen(kind, n, out, off=0, bump=0):
    subprocess.run([PY, "-I", "/src/ogtest/gen.py", kind, str(n), out, str(off), str(bump)], check=True, stdout=subprocess.DEVNULL)
def ingest(name, src, table, strategy, dest=D, src_is_og=False, extra=()):
    if src_is_og:
        cmd = [ING, "ingest", "--source-uri", D, "--source-table", table, "--dest-uri", dest, "--dest-table", "main.t"]
    else:
        cmd = [ING, "ingest", "--source-uri", f"parquet://{src}", "--source-table", "x", "--dest-uri", dest, "--dest-table", table]
    cmd += ["--incremental-strategy", strategy, "--yes", "--progress", "log", "--no-load-timestamp", "--no-run-id", *extra]
    t0 = time.perf_counter(); p = subprocess.run(cmd, capture_output=True, text=True); dt = time.perf_counter() - t0
    out = p.stdout + p.stderr
    m = re.search(r"Total Rows\s*│\s*([\d,]+)", out)
    rows = int(m.group(1).replace(",", "")) if m else 0
    r = {"seconds": round(dt, 2), "rows": rows, "rows_per_s": round(rows / dt) if rows else 0, "ok": p.returncode == 0}
    if p.returncode: r["error"] = out.strip().splitlines()[-1][:300]
    res["phases"][name] = r; print(name, r, flush=True)
    return r
subprocess.run(["/src/ogtest/reset.sh"], check=True)
threading.Thread(target=sample, daemon=True).start()
NA = max(N // 10, 1)
gen("account", NA, f"{data}/account.parquet"); gen("contact", N, f"{data}/contact.parquet")
gen("worksat", N, f"{data}/worksat.parquet"); gen("doc", N, f"{data}/doc.parquet")
K = -(-N // 86400) + 1                      # whole days past the last original timestamp
BUMP = 86400 * K
gen("contact", N // 5, f"{data}/contact_merge.parquet", off=N - N // 10, bump=BUMP)  # 10% update, 10% new
ingest("append_account", f"{data}/account.parquet", "Account", "append")
ingest("append_contact", f"{data}/contact.parquet", "Contact", "append")
ingest("append_edge_worksat", f"{data}/worksat.parquet", "WorksAt", "append")
ingest("append_doc_vector8", f"{data}/doc.parquet", "Doc", "append")
res["rss_after_append_mb"] = rss["peak"]
ingest("merge_contact_20pct", f"{data}/contact_merge.parquet", "Contact", "merge", extra=["--primary-key", "contact_id"])
ingest("extract_full_contact", None, "Contact", "replace", dest=f"duckdb:////tmp/bench_{label}.duckdb", src_is_og=True)
import datetime as _dt
iso = (_dt.datetime(2026, 1, 1) + _dt.timedelta(seconds=BUMP)).strftime("%Y-%m-%dT%H:%M:%SZ")  # rows the merge touched
ingest("extract_incremental_changed", None, "Contact", "merge", dest=f"duckdb:////tmp/bench_inc_{label}.duckdb", src_is_og=True,
       extra=["--incremental-key", "updated_at", "--interval-start", iso, "--primary-key", "contact_id"])
ingest("extract_full_edge_worksat", None, "WorksAt", "replace", dest=f"duckdb:////tmp/bench_e_{label}.duckdb", src_is_og=True)
ingest("replace_edge_worksat", f"{data}/worksat.parquet", "WorksAt", "replace")
ingest("replace_doc_leaf_node", f"{data}/doc.parquet", "Doc", "replace")
ingest("replace_contact_refused", f"{data}/contact.parquet", "Contact", "replace")
rss["stop"] = True; res["rss_peak_mb"] = rss["peak"]
counts = subprocess.run(["/src/ogtest/og.sh", "counts"], capture_output=True, text=True).stdout.strip()
res["final_counts"] = counts
json.dump(res, open(f"/src/ogtest/results-{label}.json", "w"), indent=1); print(counts, "rss", rss["peak"])
