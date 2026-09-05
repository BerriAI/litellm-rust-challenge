#!/usr/bin/env python3
"""A minimal streaming HTTP/1 client for the demo.

Why not curl: I want to *prove streaming*, so I record a monotonic timestamp
for every chunk the router hands back and show the first byte arrives well
before the stream completes. curl -N could show this too, but a raw socket lets
me capture the exact response bytes AND the arrival timeline in one place.

Writes the raw response (head + body) to argv[3] and prints a per-chunk arrival
timeline to stdout.
"""
import socket
import sys
import time

HOST = "127.0.0.1"


def main():
    port = int(sys.argv[1])
    body_json = sys.argv[2].encode()
    raw_out = sys.argv[3]

    req = (
        b"POST /v1/messages HTTP/1.1\r\n"
        b"Host: 127.0.0.1\r\n"
        b"Content-Type: application/json\r\n"
        b"Accept: text/event-stream\r\n"
        b"Content-Length: " + str(len(body_json)).encode() + b"\r\n"
        b"\r\n" + body_json
    )

    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.connect((HOST, port))
    s.sendall(req)

    raw = b""
    t0 = time.monotonic()
    first = None
    print("  chunk#   t(ms)   +bytes   cumulative")
    print("  ------   -----   ------   ----------")
    i = 0
    s.settimeout(20.0)
    while True:
        chunk = s.recv(65536)
        if not chunk:
            break
        now = (time.monotonic() - t0) * 1000.0
        if first is None:
            first = now
        raw += chunk
        i += 1
        print(f"  {i:>6}   {now:>5.0f}   {len(chunk):>6}   {len(raw):>10}", flush=True)
    complete = (time.monotonic() - t0) * 1000.0
    s.close()

    with open(raw_out, "wb") as f:
        f.write(raw)

    print(f"\n  first byte at {first:.0f} ms; stream completed at {complete:.0f} ms", flush=True)
    if first is not None and complete - first >= 100.0:
        print("  -> first byte arrived well before completion: this was STREAMED, not buffered.", flush=True)
    else:
        print("  -> WARNING: first byte and completion were close; streaming not clearly demonstrated.", flush=True)


if __name__ == "__main__":
    main()
