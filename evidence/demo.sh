#!/bin/sh
# Semantics demo against the local server, through the real ingestr binary. Output is the evidence.
cd /src/ogtest; ./reset.sh
run(){ echo; echo "\$ ingestr ingest ... $*"; ./ing.sh "$@" 2>&1 | grep -E "Total Rows|Error|completed"; }
for k in account contact worksat doc; do .venv/bin/python gen.py $k 1000 data/${k}_1k.parquet >/dev/null; done
.venv/bin/python gen.py contact 20000 data/contact_20k.parquet >/dev/null
echo "== append, then the same append again (refused, not duplicated)"
run parquet://data/account_1k.parquet x Account append
run parquet://data/account_1k.parquet x Account append
./og.sh counts
echo; echo "== merge is idempotent"; run parquet://data/account_1k.parquet x Account merge --primary-key account_id; run parquet://data/account_1k.parquet x Account merge --primary-key account_id; ./og.sh counts
echo; echo "== edges: nodes first, then a keyed edge; merge twice leaves 1000"
run parquet://data/contact_1k.parquet x Contact append
run parquet://data/worksat_1k.parquet x WorksAt merge --primary-key _from --primary-key _to
run parquet://data/worksat_1k.parquet x WorksAt merge --primary-key _from --primary-key _to
./og.sh counts
echo; echo "== keyless edge: append works (generated ids), merge is refused because it would duplicate"; run parquet://data/mentions_5.parquet x Mentions append; run parquet://data/mentions_5.parquet x Mentions merge
echo; echo "== replace a node type that edges reference (refused)"; run parquet://data/account_1k.parquet x Account replace
echo; echo "== replace an edge type (staging branch, atomic)"; run parquet://data/worksat_1k.parquet x WorksAt replace; ./og.sh counts; curl -s -H 'Authorization: Bearer tok' -H 'Omnigraph-Http-Api: 0.14' localhost:8080/graphs/crm/branches; echo
echo; echo "== partial merge: source lacks the email property (refused), then accepted with allow_partial_merge"
run parquet://data/contact_noemail_1k.parquet x Contact merge --primary-key contact_id
DEST='omnigraph://127.0.0.1:8080/crm?secure=false&token=tok&allow_partial_merge=true' run parquet://data/contact_noemail_1k.parquet x Contact merge --primary-key contact_id
echo; echo "== vector column"; run parquet://data/doc_1k.parquet x Doc append; ./og.sh q 'query p() { match { $n: Doc } return { $n.doc_id, $n.embedding } order { $n.doc_id asc } limit 1 }' | cut -c1-250
echo; echo "== no strategy, unknown type"; /src/ingestr/bin/ingestr ingest --source-uri parquet://data/contact_1k.parquet --source-table x --dest-uri 'omnigraph://127.0.0.1:8080/crm?secure=false&token=tok' --dest-table Contact --yes 2>&1 | grep Error; run parquet://data/contact_1k.parquet x Nope append
echo; echo "== lost response on commit 2 of a 20,000-row append (proxy applies it, drops the reply)"
.venv/bin/python dropproxy.py 8081 8080 2 > /tmp/proxy.log 2>&1 & PROXY=$!; sleep 1
./reset.sh >/dev/null; DEST='omnigraph://127.0.0.1:8081/crm?secure=false&token=tok' ./ing.sh parquet://data/contact_20k.parquet x Contact append --debug 2>&1 | grep -E "rows in|Error|Total Rows"; cat /tmp/proxy.log; ./og.sh counts; kill $PROXY
echo; echo "== lost response on a replace (chunk 2 of the staging load is replayed)"
./reset.sh >/dev/null; ./ing.sh parquet://data/account_1k.parquet x Account append >/dev/null; ./ing.sh parquet://data/contact_20k.parquet x Contact append >/dev/null
.venv/bin/python dropproxy.py 8081 8080 2 > /tmp/proxy2.log 2>&1 & PROXY=$!; sleep 1
DEST='omnigraph://127.0.0.1:8081/crm?secure=false&token=tok' ./ing.sh parquet://data/contact_20k.parquet x Contact replace --debug 2>&1 | grep -E "rows in|Error|Total Rows"; cat /tmp/proxy2.log; ./og.sh counts; kill $PROXY
echo; echo "== atomic merge that fails on row 16384 leaves the target untouched; non-atomic leaves a prefix"
./reset.sh >/dev/null; DEST='omnigraph://127.0.0.1:8080/crm?secure=false&token=tok&atomic=true' ./ing.sh parquet://data/contact_bad.parquet x Contact merge --primary-key contact_id 2>&1 | grep Error; ./og.sh counts
./ing.sh parquet://data/contact_bad.parquet x Contact merge --primary-key contact_id 2>&1 | grep Error; ./og.sh counts
