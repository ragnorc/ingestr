#!/bin/sh
BIN=/src/omnigraph/target/release
[ -f /tmp/server.pid ] && kill $(cat /tmp/server.pid) 2>/dev/null; sleep 1
rm -rf /tmp/og-data; mkdir /tmp/og-data
cd /src/ogtest/cluster && $BIN/omnigraph cluster apply --target /tmp/og-data --config . --as act-etl >/tmp/apply.log 2>&1 || { tail /tmp/apply.log; exit 1; }
OMNIGRAPH_SERVER_BEARER_TOKENS_JSON='{"act-etl":"tok"}' nohup $BIN/omnigraph-server --cluster file:///tmp/og-data --bind 127.0.0.1:8080 >/tmp/server.log 2>&1 &
echo $! > /tmp/server.pid
for i in $(seq 30); do curl -sf localhost:8080/healthz >/dev/null && exit 0; sleep 1; done; exit 1
