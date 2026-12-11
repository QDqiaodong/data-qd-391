# Event-time holdback service

A trusted local telemetry ingest service accepts newline-delimited JSON over persistent TCP connections. Registered producers `offer` a short text event with an integer `time`, then publish a `watermark` that confirms no more events through that time. `drain` releases events in chronological order, with arrival order breaking ties, through the lowest active producer watermark. When every producer is suspended, the frontier stays unchanged. Draining removes events and, by default, state lives in memory.

Operators can `suspend` a stalled producer and later `resume` it with a watermark at or beyond the current frontier. Membership updates require the current `generation`, starting at zero. The server retains queued events from suspended producers and rejects new events at or below a committed frontier or producer watermark. A full queue rejects the new event.

## Persistent mode

Passing both `state_dir` and `replay_capacity` switches a `Holdback` into durable mode. State is kept in a dedicated directory and every successful write is fsynced to an append-only JSON-line journal before its acknowledgement is returned, so a process that exits abruptly can be reopened with the same configuration and directory and recover:

- the pending queue with arrival-order tie breaking,
- producer watermarks, suspended members and the membership generation,
- the closed frontier and the publish position (per-event sequence numbers),
- audit acknowledgement progress, and
- open investigation reports.

Construction enforces `1 <= capacity <= replay_capacity <= 128`, between 1 and 128 distinct non-empty producer names of at most 64 UTF-8 bytes each, and raises `ValueError` otherwise. With neither keyword supplied the original in-memory behavior, TCP JSON-line protocol and response shapes are unchanged.

Published events carry a `seq` that starts at 1 and increases without gaps. `drain` still returns `frontier` and `events`; each event gains its `seq`. The online replay window keeps at most `replay_capacity` events and only evicts the earliest *acked* events, and only as many as a publish needs to make room. The whole pending queue therefore occupies at most one replay window. Events are released one same-time group at a time within the active watermark: the first group that does not fit (or is not yet watermarked) is retained wholesale and the frontier stops one before that group's time. `resume` is judged against the actually closed frontier.

Auditors confirm the contiguous prefix durably stored downstream with `{"op": "ack", "through": n}`, receiving `{"acked": n}`. `through` ranges from 0 to the last published sequence; repeated or smaller legal values return the current progress without changing it.

Subscribers page the online window with `{"op": "replay", "after": s, "limit": n}` where `after >= 0` and `1 <= limit <= 128`. The reply carries the full retained interval as `first` and `last` (an empty interval is encoded `first = last + 1`) plus the events with `seq > after`. `after < first - 1` answers `{"error": "replay gap"}` with the interval; `after > last` or invalid parameters are errors. Failed reads never advance state.

Investigators call `open_report` to freeze the currently replayable interval and its contents and receive a `report_id`. `read_report` pages that frozen snapshot with the same paging and gap rules, and `close_report` releases it. At most one report may be open at a time; a conflicting open, an unknown or already-closed id is an error, and closed ids can never be reused. Eviction from the live window never removes content from an open report, and opening a report never changes drain eligibility.

After every successful write acknowledgement, the sum of the logical lengths of all regular files in the state directory (journal and temporary files included) stays within `256 KiB + 4 KiB × (capacity + 2 × replay_capacity)`, including while reports stay open and the queue keeps draining and acknowledging. The journal compacts to a whole-file snapshot once it crosses a quarter of that budget.

### Storage-fault tolerance (plain single-instance mode)

A plain persistent instance (no attachments, retention erasure or handoff) keeps serving audit traffic while its state directory is stalled or temporarily full. Writes run through a group-commit pipeline: concurrently arriving requests are staged on a private shadow copy of the last committed state and then made durable together with a single fsync, so a burst of small requests on a slow disk costs one sync rather than one per request. A short state lock guards only the in-memory committed state and is never held across disk I/O.

While a write is waiting on storage, other established connections keep answering from the most recently committed state. `replay` and `read_report` return the previously committed interval and contents, and an `ack` whose `through` exceeds the committed last sequence is rejected with `{"error": "ack beyond committed sequence"}` even when an in-flight publishing batch already assigns that sequence; each of these reads or rejections completes without waiting for the writer. A legal `ack` still goes to disk before it can succeed.

A write that cannot be persisted because the directory is temporarily unable to take more bytes answers `{"error": "storage unavailable"}` on the same open connection. The journal is rolled back to its last committed prefix, the shadow is discarded, and no business side effect survives — not even after a reopen — so the four effects of one `drain` (pending removal, frontier advance, sequence assignment and replay eviction) always become visible together, only once durable. On recovery the original connection can simply retry the same operation. If a process exits abruptly before a reply is sent, that write is either fully present or fully absent, while every write whose success reply was already delivered is retained.

## Live handoff to a standby

A persistent instance can hand service over to a spare without dropping collector connections. Start the spare with `--standby`, its own state directory, and the same producers and capacity configuration; until it takes over it answers `offer`, `watermark` and `drain` with `{"error": "standby inactive"}`.

On the in-service instance:

- `{"op": "prepare_handoff", "port": p}` registers the standby's local TCP port and returns `{"preparing": true}`. One target is registered at a time; re-registering the same target is allowed, switching targets is rejected. From then on every committed journal prefix is mirrored to the standby in the background, including after the standby restarts or the journal compacts.
- `{"op": "handoff_status"}` returns `{"ready": bool}`; `true` means the standby has persistently received the complete committed prefix so far.
- `{"op": "promote"}` switches over. While the standby is unreachable or behind it fails with `{"error": "standby not current"}` and the in-service instance keeps accepting writes. On success it returns `{"active": true}` (retries return the same), the standby becomes the active instance, and the original instance transparently proxies its own connections to it, so the original connection and direct connections to the standby observe the same active queue and publish sequence.

Once promoted, the standby owns the pending order, publish and acknowledgement progress, membership state and open reports; the original instance and its state directory can be retired, and the promoted instance reopened from its own directory keeps serving independently.

## Idempotent serial offers

In persistent mode `offer` may carry a `serial`: an integer from 1 to 2⁶³−1 that increases per producer. The service remembers each producer's last successful numbered submission. Retrying the same serial with the same `time` and `value` returns the original acknowledgement without enqueueing again, regardless of watermark, queue or instance changes; reusing the serial with different content answers `{"error": "offer serial conflict"}` and a smaller serial answers `{"error": "stale offer serial"}`. These checks run before watermark and capacity checks, failed offers consume no serial, and unnumbered offers behave as before.

## Retention erasure (`redact`)

Passing `retention_erase=True` to a persistent `Holdback` opts the directory into producer-cutoff body erasure (the CLI flag is `--retention-erase`). An already existing persistent directory can simply be reopened with the flag; a directory that was never enabled keeps the original interface and behaviour, and once a directory has erase mode on, reopening it without the switch still enforces its boundaries — the durable marker and boundaries live in the state directory, and erased bodies cannot be restored by turning the switch off. Erase mode is single-instance only: constructing a standby with the flag, opening an erase-marked directory as a standby, or calling `prepare_handoff`/`handoff_status`/`promote` on an erase-enabled instance is rejected. TCP remains newline-delimited JSON.

The operator sends `{"op": "redact", "producer": "<registered>", "through": n}` where `n` is an integer in the same range as `offer.time` (`0 <= n < 2⁶³`). The service erases the bodies of that producer's events with `time <= through` and replies `{"redacted_through": <boundary>}`. Each producer has exactly one inclusive boundary that never moves backwards: repeating the same request or sending a smaller legal `through` returns the current boundary with no rewrite; an unknown producer or an out-of-range/non-integer `through` is an error with no side effects. A boundary may lie above the current watermark and every event time. A lost reply is safe to retry with the same request: it returns the already committed boundary.

Erasure replaces only payload bytes. Events inside the range that are still in the queue keep their original slots, arrival orders, watermark/capacity/group behaviour and get their `seq` only when their same-time group is published; no interval is shortened, no sequence number is skipped and no slot is released early. In `drain`, `replay` and `read_report`, an erased event keeps `seq`, `time` and `producer` and carries `"redacted": true` instead of `value` (the key is absent). The replay `first`/`last` interval, `ack` progress, report paging and replay-gap rules are unchanged; events of other producers — including events whose body text is identical — keep their original `value`. Open and closed investigation reports are scrubbed as well, and a redact commit atomically rewrites the journal as a clean whole-state snapshot: when the success reply is sent, every regular file in the state directory (old journal records, closed-report remnants and temp files included) is free of the erased bodies, while the usual disk budget still applies to the directory. The atomic rename is the commit point, so a hard exit before the reply leaves either the pre-erasure directory or the fully erased one — never a half-erased state — and a later reopen restores the boundary, placeholders and all other confirmed writes.

Offers whose event time is at or below the producer's boundary are rejected with `{"error": "retention erased"}`; this judgement runs before serial deduplication, watermark and capacity checks, and a rejected offer consumes no serial. The producer's serial floor is retained even when its last successful numbered event was erased: retrying that serial at its original in-range time is itself answered `retention erased`; reusing the same serial with a time outside the boundary answers `offer serial conflict`, and a smaller serial at an outside time answers `stale offer serial`. Offers outside the boundary are accepted exactly as before.

## Chunked telemetry attachments

Passing `attachments=True` to a persistent `Holdback` (the CLI flag is `--attachments`) opts the directory into chunked attachment delivery. The durable marker keeps the mode on across reopens even when the switch is omitted — an attachment-marked directory never reopens as a plain one — and a directory that never enabled the mode keeps the original interface and behaviour. Attachment mode is single-instance only: it cannot be combined with retention erasure, a standby instance or live handoff, and the original directory, plain `offer` rules and replies are unchanged.

A producer reserves an attachment with `{"op": "begin_attachment", "producer": p, "id": n, "time": t, "bytes": b}` where `id` is a per-producer increasing positive integer below 2⁶³ and `bytes` is an integer from 1 to 8 MiB. A new reservation obeys the usual producer, watermark and capacity limits, occupies one pending slot at its event time with its own arrival order, and reserves its declared length from an instance-wide 8 MiB quota, answering `{"error": "attachment quota exhausted"}` when none is left. Success replies `{"id": n}`; retrying the same identity and parameters while the reservation is retained returns the original reply, changing parameters or reusing a released id is an error, and rejections consume no id. Upload, commit and cancel all locate the reservation by `producer` and `id`.

`put_attachment` carries a zero-based `index` and standard Base64 `data`; one chunk decodes to 256 KiB (the last one may be short) and only complete in-range chunks are accepted. Chunks may arrive out of order; a confirmed chunk is immutable, so a faithful retry returns `{"stored": index}` while different bytes answer `{"error": "attachment chunk conflict"}`. `commit_attachment` replies `{"committed": id}` once every chunk is confirmed and `{"error": "attachment incomplete"}` otherwise; chunks and commits stay legal after the watermark moves on, and committed attachments keep serving the idempotent retries without changing data. Every confirmed write is durable before its reply, so a hard exit followed by a reopen resumes the upload exactly where it was acknowledged. `cancel_attachment` abandons an uncommitted reservation with `{"canceled": id}`, releasing its slot and quota; afterwards the id accepts no more uploads and cannot be reused.

`drain` holds back a whole same-time group containing an uncommitted attachment — and everything later — without evicting older replay events, closing the frontier just before the group. Once committed, the group publishes under the original watermark, queue-order and replay-capacity rules, and attachment events appear in `drain`, `replay` and `read_report` as `seq`, `time`, `producer`, `attachment` (the numeric id) and `bytes`.

Auditors read `{"op": "read_attachment", "seq": s, "offset": o, "length": n}` with a non-negative byte offset and a length from 1 to 256 KiB, optionally naming an open `report_id`, and receive `{"data": "<Base64>"}` from the online window or that report; evicted, out-of-range or otherwise unreadable positions are errors. An attachment's data and quota are retained while the pending slot, the online replay position or an open report still references them, and are released with the reply of the operation that drops the last reference (`cancel_attachment`, a `drain` eviction or `close_report`). At every successful reply and before a reopened instance accepts clients, the logical lengths of all regular files in the state directory — journal, attachment data files and temp files included — stay within the original budget plus 8 MiB.

Python 3.11 standard library. The original synthetic demo runs a loopback server, releases values `[E, W]` at time 10 after suspending the stalled producer, rejects a late value, and accepts time 12 over the original connection.

```sh
python3 -B -m unittest -v
python3 -B demo.py
python3 -B holdback.py east west --port 7700
python3 -B holdback.py east west --capacity 4 --replay-capacity 4 \
    --state-dir ./state --port 7700
python3 -B holdback.py east west --capacity 4 --replay-capacity 4 \
    --state-dir ./state --port 7700 --retention-erase
python3 -B holdback.py east west --capacity 4 --replay-capacity 4 \
    --state-dir ./state --port 7700 --attachments
python3 -B holdback.py east west --capacity 4 --replay-capacity 4 \
    --state-dir ./standby-state --port 7701 --standby
```
