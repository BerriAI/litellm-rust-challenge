#!/usr/bin/env python3
"""A tiny, single-purpose SSE upstream for the byte-exact relay demo.

It serves ONE thing: a fixed sequence of Anthropic-style SSE frames that
deliberately includes an *unknown / future* event type the harness has never
heard of (`event: some_future_event_2099`). Frames are sent with a gap between
them so a client can observe streaming (first byte well before completion), and
the response is framed with `Connection: close` so the body ends at EOF.

Crucially it writes the exact bytes it will put on the wire as the response
BODY to a sidecar file (argv[2]) before serving, so the demo can prove the
client received those bytes byte-for-byte. There is no cleverness here on
purpose: the upstream's truth is a file on disk.
"""
import socket
import sys
import time

# The response BODY, exactly as it goes on the wire. The second frame is an
# event type no Anthropic SDK or the challenge harness knows about; a router
# that parses-and-rebuilds SSE would drop or mangle it. A byte-splice must not.
FRAMES = [
    b'event: message_start\ndata: {"type":"message_start","message":{"id":"msg_demo","role":"assistant"}}\n\n',
    b'event: some_future_event_2099\ndata: {"speculative":true,"note":"an event type from the future","n":1}\n\n',
    b'event: content_block_delta\ndata: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"hello"}}\n\n',
    b'event: content_block_delta\ndata: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":" world"}}\n\n',
    b'event: message_stop\ndata: {"type":"message_stop"}\n\n',
]
GAP_S = 0.15  # inter-frame gap so streaming is observable


def main():
    port = int(sys.argv[1])
    body_out = sys.argv[2]

    body = b"".join(FRAMES)
    with open(body_out, "wb") as f:
        f.write(body)

    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("127.0.0.1", port))
    srv.listen(16)
    print(f"sse_mock: listening on 127.0.0.1:{port}; body={len(body)} bytes -> {body_out}", flush=True)

    # Serve one request then exit (the demo issues exactly one streaming call).
    conn, _ = srv.accept()
    # Drain the request head + body so the router's write completes cleanly.
    conn.settimeout(5.0)
    buf = b""
    try:
        while b"\r\n\r\n" not in buf:
            chunk = conn.recv(4096)
            if not chunk:
                break
            buf += chunk
        # Best-effort body drain by Content-Length; not needed for correctness.
        head = buf.split(b"\r\n\r\n", 1)[0].decode("latin1")
        clen = 0
        for line in head.split("\r\n"):
            if line.lower().startswith("content-length:"):
                clen = int(line.split(":", 1)[1].strip())
        have = len(buf.split(b"\r\n\r\n", 1)[1]) if b"\r\n\r\n" in buf else 0
        while have < clen:
            chunk = conn.recv(4096)
            if not chunk:
                break
            have += len(chunk)
    except socket.timeout:
        pass

    # Response head: text/event-stream, Connection: close (Framing::Close). The
    # router rewrites the HEAD; only the BODY must survive byte-identical.
    conn.sendall(
        b"HTTP/1.1 200 OK\r\n"
        b"Content-Type: text/event-stream\r\n"
        b"Cache-Control: no-cache\r\n"
        b"Connection: close\r\n"
        b"\r\n"
    )
    for frame in FRAMES:
        conn.sendall(frame)
        time.sleep(GAP_S)
    conn.shutdown(socket.SHUT_WR)
    conn.close()
    srv.close()
    print("sse_mock: served one streaming response, exiting", flush=True)


if __name__ == "__main__":
    main()
