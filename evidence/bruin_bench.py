"""Same phases as bench.py, driven by `bruin run` on a pipeline whose assets use the omnigraph connection.
usage: bruin_bench.py N label"""
import sys, os, json, time, subprocess, threading, re, datetime as dt
N = int(sys.argv[1]); label = sys.argv[2]
PY = "/src/ogtest/.venv/bin/python"; BR = "/src/bruin/bin/bruin"; PROJ = "/src/ogtest/bruinproj"
data = f"/src/ogtest/data/{label}"
res = {"n": N, "phases": {}}; rss = {"peak": 0, "stop": False}
def sample():
    pid = open("/tmp/server.pid").read().strip()
    while not rss["stop"]:
        try:
            for ln in open(f"/proc/{pid}/status"):
                if ln.startswith("VmRSS"): rss["peak"] = max(rss["peak"], int(ln.split()[1]) // 1024)
        except OSError: pass
        time.sleep(0.1)
def bruin(name, asset, *flags):
    t0 = time.perf_counter()
    p = subprocess.run([BR, "run", *flags, f"pipe/assets/{asset}.asset.yml"], cwd=PROJ, capture_output=True, text=True)
    s = time.perf_counter() - t0; out = p.stdout + p.stderr
    m = re.search(r"Total Rows\s*│\s*([\d,]+)", out); rows = int(m.group(1).replace(",", "")) if m else 0
    r = {"seconds": round(s, 2), "rows": rows, "rows_per_s": round(rows / s) if rows else 0, "ok": p.returncode == 0}
    if p.returncode:
        errs = [l for l in out.splitlines() if "Error" in l or "error" in l]; r["error"] = (errs[-1] if errs else out.strip().splitlines()[-1])[-300:]
    res["phases"][name] = r; print(name, r, flush=True)
subprocess.run(["/src/ogtest/reset.sh"], check=True)
for f in ("src.duckdb", "out.duckdb"):
    try: os.remove(f"{PROJ}/{f}")
    except OSError: pass
load = ";".join(f"create table {k} as select * from read_parquet('{data}/{k}.parquet')" for k in ("account", "contact", "worksat", "doc", "contact_merge"))
subprocess.run([PY, "-I", "-c", f"import duckdb; c=duckdb.connect('{PROJ}/src.duckdb'); [c.sql(s) for s in {load!r}.split(';')]"], check=True)
threading.Thread(target=sample, daemon=True).start()
K = -(-N // 86400) + 1
start = (dt.date(2026, 1, 1) + dt.timedelta(days=K)).isoformat()
for n, a in [("append_account", "load_account"), ("append_contact", "load_contact"), ("append_edge_worksat", "load_worksat"), ("append_doc_vector8", "load_doc"),
             ("merge_contact_20pct", "merge_contact"), ("extract_full_contact", "extract_full_contact")]:
    bruin(n, a)
bruin("extract_incremental_changed", "extract_incremental_contact", "--start-date", start, "--end-date", "2027-01-01")
for n, a in [("extract_full_edge_worksat", "extract_full_worksat"), ("replace_edge_worksat", "replace_worksat"), ("replace_doc_leaf_node", "replace_doc"), ("replace_contact_refused", "replace_contact")]:
    bruin(n, a)
rss["stop"] = True; res["rss_peak_mb"] = rss["peak"]
res["final_counts"] = subprocess.run(["/src/ogtest/og.sh", "counts"], capture_output=True, text=True).stdout.strip()
json.dump(res, open(f"/src/ogtest/results-bruin-{label}.json", "w"), indent=1); print(res["final_counts"], "rss", rss["peak"])
