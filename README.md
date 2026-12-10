# Event-time holdback service

A trusted local telemetry ingest service accepts newline-delimited JSON over persistent TCP connections. Registered producers `offer` a short text event with an integer `time`, then publish a `watermark` that confirms no more events through that time. `drain` releases events in chronological order, with arrival order breaking ties, through the lowest active producer watermark. When every producer is suspended, the frontier stays unchanged. Draining removes events and state lives in memory.

Operators can `suspend` a stalled producer and later `resume` it with a watermark at or beyond the current frontier. Membership updates require the current `generation`, starting at zero. The server retains queued events from suspended producers and rejects new events at or below a committed frontier or producer watermark. A full queue rejects the new event.

Python 3.11 standard library. The original synthetic demo runs a loopback server, releases values `[E, W]` at time 10 after suspending the stalled producer, rejects a late value, and accepts time 12 over the original connection.

```sh
python3 -B -m unittest -v
python3 -B demo.py
python3 -B holdback.py east west --port 7700
```
