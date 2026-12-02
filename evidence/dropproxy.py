"""HTTP proxy to the local server that applies the Nth POST /load/ndjson, then drops its response.
usage: dropproxy.py PORT UPSTREAM_PORT N[,N...]"""
import asyncio, sys
port, up, drops = int(sys.argv[1]), int(sys.argv[2]), {int(x) for x in sys.argv[3].split(',') if x}
count = 0
async def read_req(r):
    head = await r.readuntil(b"\r\n\r\n")
    cl = 0
    for ln in head.split(b"\r\n"):
        if ln.lower().startswith(b"content-length:"): cl = int(ln.split(b":")[1])
    body = await r.readexactly(cl) if cl else b""
    return head, body
async def handle(r, w):
    global count
    try:
        while True:
            head, body = await read_req(r)
            ur, uw = await asyncio.open_connection("127.0.0.1", up)
            uw.write(head.replace(b"\r\n\r\n", b"\r\nConnection: close\r\n\r\n", 1) + body); await uw.drain()
            resp = await ur.read(-1)  # server closes? use content-length aware read below
            uw.close()
            is_load = head.startswith(b"POST /graphs/") and b"/load/ndjson" in head.split(b"\r\n")[0]
            if is_load:
                count += 1
                if count in drops:
                    print(f"dropping response of load #{count}", flush=True); w.close(); return
            w.write(resp); await w.drain()
    except (asyncio.IncompleteReadError, ConnectionError):
        pass
    finally:
        w.close()
async def main():
    s = await asyncio.start_server(handle, "127.0.0.1", port); await s.serve_forever()
asyncio.run(main())
