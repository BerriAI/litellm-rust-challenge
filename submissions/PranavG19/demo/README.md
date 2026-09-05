# demo/: see the two claims for yourself

This is a runnable demo of the two things this submission is actually about:

1. **SSE fidelity.** The router relays the upstream's Server-Sent-Events
   **byte-for-byte**, including an event type it has never seen
   (`some_future_event_2099`), and it **streams** them (first byte long before
   completion) rather than buffering the whole body.
2. **Memory.** At **5,000 concurrent streams** the router's peak `VmHWM` stays
   well under the **64 MiB** cap (measured live at ~38.6 MiB).

## Files

| file | what it is |
|------|-----------|
| `demo.sh` | the driver: builds, runs Part A (SSE) then Part B (5k soak), prints a verdict |
| `sse_mock.py` | a tiny SSE upstream that emits a fixed frame sequence (incl. the unknown event) and writes the exact body bytes it sends to a file, so the comparison is against ground truth |
| `sse_client.py` | a raw-socket streaming client that records each chunk's arrival time (proves streaming) and saves the raw response |
| `demo-transcript.txt` | a **captured transcript of a real run**, read this if you don't want to run anything |

## How to run

Run it **inside the pinned bench container**. The soak reads peak RSS from
`/proc/<pid>/status`, which does not exist on macOS; the container also has
`cargo` and `python3`.

```sh
export DOCKER_HOST="unix:///path/to/colima/docker.sock"   # your Colima socket
CTR=litellm-demo-$USER                                    # any unique name
docker run -d --name "$CTR" litellm-baseline:bd0579e-rust197 sleep infinity
docker cp submissions/PranavG19 "$CTR:/work/submissions/PranavG19"
docker exec "$CTR" sh -c 'cd /work && sh submissions/PranavG19/demo/demo.sh'
# cleanup (the environment hook blocks `docker rm -f`, so stop then rm):
docker stop "$CTR"; docker container rm "$CTR"
```

`demo.sh` raises the fd limit itself (`ulimit -n 65536`, mandatory since 5,000
streams need >10,000 fds), locates the repo root from its own path, and prints
every command's **raw exit code**.

## What to look for

**Part A (SSE):**
- `SSE_BYTE_EXACT_EXIT=0` and `upstream body: 495 bytes  client body: 495 bytes`.
  `cmp` of what the upstream *sent* against what the client *received* is a
  clean match. (Only the response **head** is rewritten: hop-by-hop headers
  stripped, `Connection` injected. The **body** is spliced verbatim.)
- `UNKNOWN_EVENT_FORWARDED_EXIT=0` printing `event: some_future_event_2099`.
  A future event type the harness has never heard of survives untouched, because
  the router forwards wire bytes and never parses-and-rebuilds the stream.
- The per-chunk timeline: **first byte at ~2 ms, completion at ~780 ms**, with
  ~150 ms gaps between chunks. First byte far before completion = streamed, not
  whole-body-buffered.

**Part B (memory):**
- The `[live]` lines: the router's `VmHWM` climbing and **settling under
  ~39.5 MiB**, against the `cap=65536 KiB`, sampled directly from `/proc` every
  250 ms, independent of `bench`.
- `PHASE 1 PASS: soak completed 5000 streams at 5000 concurrency; peak RSS ~39548 KiB`
  and `BENCH_EXIT=0`. The harness itself agrees, and the run qualifies.
- `SCORE 0.00 µs`, added TTFT clamped to the noise floor on this hardware (see
  `WRITEUP.md §4` and `INTERVIEW.md Q1` for why the score is *not* the story).

A real run ends with `demo.sh: PASS` and exit code 0.

## On the asciinema recording

`asciinema` is **not installed** in `litellm-baseline:bd0579e-rust197` (verified:
`command -v asciinema` returns nothing) and is not available from the image's
minimal/offline apt mirror, so **no `.cast` was produced**. Faking one from a
different environment would defeat the purpose. `demo-transcript.txt` is a real
captured run and is the artifact to read. If you run the demo in an environment
that has `asciinema`, wrapping the `docker exec` line above in `asciinema rec`
records it verbatim.
