# object-ingest-patterns

Fifteen ways to make sure every reading sent to object storage gets processed, side by side.
They share the same storage, the same fake sensors and the same processing step. The first five
differ in how the worker finds new objects; the next five change what the gateway's answer means
or what is tracked; `split` separates readings that must be handled within seconds from the archive;
`edge-batch` moves the buffering onto the edge, and `edge-pull` does the same with no database
on the write path, a worker that pulls, and progress per device; `ledger` is the request-ID design with a queue
and a status table, as it is often proposed; and `edge-ledger` keeps that ledger but takes the ID from
the edge and the database off the write path.

| Pattern | Write path | Where the database sits | Worker finds new objects by |
| --- | --- | --- | --- |
| `notify` | client PUTs to S3 | outside the write path (processed keys only) | SQS messages that **S3 itself** sends |
| `gateway` | client POSTs to a gateway: `INSERT request (pending)` → PUT → `UPDATE uploaded` | **inside** the write path | `uploaded` rows in the `requests` table |
| `list` | client PUTs to S3 under a minute prefix | outside the write path (processed keys only) | listing the last few minute prefixes |
| `register` | client POSTs to a gateway: PUT under a minute prefix → `INSERT registration` (allowed to fail) | outside the write path (per-request rows) | `uploaded` rows in the `registrations` table, which a reconciler fills in from listings |
| `enqueue` | client POSTs to a gateway: PUT under a minute prefix → send a message to a queue (allowed to fail) | outside the write path (processed keys only) | queue messages sent by the gateway, which a reconciler resends from listings |
| `idempotent` | like `register`, but the key comes from the edge (device, run, sequence number, measurement time) | outside the write path | `registrations`, filled in by the reconciler |
| `spool` | client POSTs to a gateway that writes to its local disk and answers; an uploader PUTs and registers later | outside the write path | `registrations` |
| `batch` | client POSTs to a gateway that collects readings for 2 s and PUTs them as one object; a manifest closes each 10 s window | not used | window manifests |
| `presign` | client asks the gateway for a presigned URL, PUTs to storage directly, then calls `/uploads/complete` | outside the write path | `registrations`, filled in by `/complete` or the reconciler |
| `outbox` | client POSTs to a gateway: PUT → one transaction writes an `outbox` row; a relay sends it to a queue | **inside** the write path | queue messages from the relay |
| `split` | client POSTs to a gateway that sends the reading itself to a hot queue at once, and archives it in batches like `batch` | not used | hot path: queue messages carrying the reading; archive: window manifests |
| `edge-batch` | the edge buffers readings on its own disk and POSTs one batch per window with its own batch ID; the gateway PUTs it under a key made from that ID | outside the write path | `registrations`, filled in by the reconciler |
| `edge-pull` | like `edge-batch`, but the gateway only PUTs, under the minute it received the batch | outside the write path (the worker's own progress) | listing recent prefixes; workers split the devices between them and skip batch IDs already processed |
| `ledger` | client POSTs to a gateway: `INSERT ledger (received)` → PUT → send the ID to a queue; the consumer processes and sets `done` | **inside** the write path | queue messages; a reconciler re-enqueues rows stuck in `received` |
| `edge-ledger` | like `ledger`, but the key is the edge's (as in `idempotent`): PUT → `INSERT OR IGNORE ledger (received)` (allowed to fail) → send the ID to a queue (allowed to fail) | outside the write path (per-request rows) | queue messages; a reconciler records objects without a row and re-enqueues rows stuck in `received` |

`notify` needs storage that sends events, as AWS S3 does. The others work with storage that has
none. `enqueue` is `notify` with the gateway doing what S3 does there.

Everything runs locally: [moto](https://github.com/getmoto/moto) plays S3 and SQS as a plain
Python process, and SQLite plays the database. No Docker, no AWS account.

## Comparison

What each pattern needs to accept a reading, what its answer means, and what it costs. "Measured" marks
results from the experiments below; the rest follows from the code.

| Pattern | Must be up to accept | `200` means | Resend after a lost answer | Reconciler | Reading to processing | Database writes |
| --- | --- | --- | --- | --- | --- | --- |
| `notify` | S3 (which notifies) | stored in S3 | same key (the client names it) | not needed; failures go to a DLQ | seconds (notification) | one per object, after processing |
| `gateway` | gateway, **database**, S3 | row and object written | **new object** (gateway's ID) | needed, not built: `pending` rows, objects never marked `uploaded` | ~1 s | one per object, **before the PUT** |
| `list` | S3 | stored in S3 | same key (the client names it) | the listing is the mechanism; misses keys older than the lookback | ~2 s (scan) | one per object, after processing |
| `register` | gateway, S3 | stored; row may be deferred | **new object**, measured: 6 readings became 11 objects | needed, built | ~1 s; up to ~5 s more if the row was deferred | one per object, after the PUT |
| `enqueue` | gateway, S3 | stored; message may be missing | new object (gateway's ID) | needed, built: resends after 15 s | at once; 15 s+ if the message was lost | one per object, after processing |
| `idempotent` | gateway, S3 | stored | **same key**, measured: 0 copies | needed, built | ~1 s | one per object, after the PUT |
| `spool` | gateway and its disk | on the gateway's disk | new spool file (gateway's ID) | not needed: the spool directory is the outbox | ~1 s (upload loop) | one per object, after the PUT |
| `batch` | gateway, S3 | stored in a batch | stored twice (no ID) | not needed: manifests close windows | after the window closes (10 s+) | one per window |
| `presign` | gateway (to issue URLs), S3 | upload registered | new key per issued URL | needed, built: catches missing `/complete` | ~1 s | one per object, at `/complete` |
| `outbox` | gateway, **database**, S3 | object and outbox row written | new object (gateway's ID) | needed, not built: objects whose commit failed, measured: 6 objects, 5 rows | ~1 s (relay) | one per object, **inside the answer** |
| `split` | gateway, S3 (archive); the hot queue is best effort | archived; hot path done or `hot=False` | archived twice (no ID); hot path skips repeats | not needed: manifests close windows | hot: tens of ms, measured; archive: after the window | none for the hot path |
| `edge-batch` | edge disk, gateway, S3 | batch stored; the edge deletes its file | **same key**, measured: 0 copies in 162 readings | needed, built | after the edge's window (10 s here, 60 s in practice) | one per device per window |
| `edge-pull` | edge disk, gateway, S3 | batch stored; the edge deletes its file | same key in the same minute, a second key in a later one; the worker skips it by batch ID, measured: 5 dropped answers, each batch processed once | not needed: the listing is the mechanism | after the edge's window, plus one scan (2 s) | one per batch and one per device, written by the worker |
| `ledger` | gateway, **database**, S3, queue (a failed send answers `202`) | row, object and message written | **new ID and object**, measured: 6 readings became 14 objects, all processed | needed, built: re-enqueues rows stuck in `received` | at once; 15 s+ if the message was lost | one per object **before the PUT**, one more when done |
| `edge-ledger` | gateway, S3 (row and message may fail: `202`) | object, row and message written | **same key and ID**, measured: 0 copies, the reading the edge gave up on was still processed | needed, built: records objects without a row, re-enqueues rows stuck in `received` | at once; 15 s+ if the row or message was lost | one per object after the PUT, one more when done |

In every pattern a reading can be processed more than once, so processing must tolerate repeats.
Only `gateway`, `outbox` and `ledger` refuse readings when the database is down (measured).

## Architecture

`notify`: the storage itself tells the queue about every stored object.

```mermaid
flowchart LR
    client[producer] -- PUT --> s3[(S3 notify-raw)]
    s3 -- "ObjectCreated event" --> q[[SQS events]]
    q --> worker[notify_worker]
    worker -- GET --> s3
    worker -- "processed keys" --> db[(SQLite)]
    q -. "after 5 receives" .-> dlq[[SQS events-dlq]]
```

`gateway`: the database names the object before it is stored, so it sits in the write path.

```mermaid
flowchart LR
    client[producer] -- POST --> gw[gateway]
    gw -- "1 INSERT pending" --> db[(SQLite requests)]
    gw -- "2 PUT" --> s3[(S3 gateway-raw)]
    gw -- "3 UPDATE uploaded" --> db
    worker[gateway_worker] -- "poll uploaded" --> db
    worker -- GET --> s3
```

`list`: nothing but the storage on the write path; the worker finds objects by listing.

```mermaid
flowchart LR
    client[producer] -- "PUT minute/prefix/key" --> s3[(S3 list-raw)]
    worker[list_worker] -- "LIST recent prefixes, GET" --> s3
    worker -- "processed keys" --> db[(SQLite)]
```

`register`: store first, then register; a reconciler fills in rows that are missing.

```mermaid
flowchart LR
    client[producer] -- POST --> gw[register_gateway]
    gw -- "1 PUT" --> s3[(S3 register-raw)]
    gw -. "2 INSERT, may fail" .-> db[(SQLite registrations)]
    rec[reconcile] -- "LIST recent prefixes" --> s3
    rec -- "INSERT missing rows" --> db
    worker[register_worker] -- "poll uploaded" --> db
    worker -- GET --> s3
```

`enqueue`: store first, then enqueue; a reconciler resends what never reached the queue.

```mermaid
flowchart LR
    client[producer] -- POST --> gw[enqueue_gateway]
    gw -- "1 PUT" --> s3[(S3 enqueue-raw)]
    gw -. "2 send message, may fail" .-> q[[SQS enqueue-events]]
    q --> worker[enqueue_worker]
    worker -- GET --> s3
    worker -- "processed keys" --> db[(SQLite)]
    rec[enqueue_reconcile] -- "LIST recent prefixes" --> s3
    rec -- "unprocessed and older than 15 s" --> db
    rec -- "resend" --> q
```

`idempotent`: the edge names the reading, so a resend overwrites the same key.

```mermaid
flowchart LR
    edge[producer] -- "POST device, run, seq, measured_at" --> gw[idempotent_gateway]
    gw -- "1 PUT measured-minute/device-run-seq" --> s3[(S3 idempotent-raw)]
    gw -. "2 INSERT OR IGNORE, may fail" .-> db[(SQLite registrations)]
    rec[reconcile] -- "LIST recent prefixes" --> s3
    rec -- "INSERT missing rows" --> db
    worker[register_worker] -- "poll uploaded" --> db
    worker -- GET --> s3
```

`spool`: the gateway's own disk is the first durable copy, and the spool directory is the outbox.

```mermaid
flowchart LR
    edge[producer] -- POST --> gw[spool_gateway]
    gw -- "write + fsync, then 200" --> disk[(spool/ on local disk)]
    up[uploader thread] -- read --> disk
    up -- "1 PUT" --> s3[(S3 spool-raw)]
    up -- "2 INSERT" --> db[(SQLite registrations)]
    up -- "3 delete file" --> disk
    worker[register_worker] -- "poll uploaded" --> db
    worker -- GET --> s3
```

`batch`: many readings per object, and a manifest per window says the window is complete.

```mermaid
flowchart LR
    edge[producer] -- "POST, held until stored" --> gw[batch_gateway]
    gw -- "every 2 s: PUT one object" --> s3[(S3 batch-raw)]
    gw -- "window closed: PUT manifest" --> s3
    worker[batch_worker] -- "LIST manifests, GET batches" --> s3
    worker -- "processed manifests" --> db[(SQLite)]
```

`presign`: the gateway hands out URLs and is not on the data path; completion has to be reported.

```mermaid
flowchart LR
    edge[producer] -- "1 POST /uploads" --> gw[presign_gateway]
    gw -- "presigned URL and key" --> edge
    edge -- "2 PUT" --> s3[(S3 presign-raw)]
    edge -. "3 POST /uploads/complete, may never come" .-> gw
    gw -- "HEAD, then INSERT" --> db[(SQLite registrations)]
    rec[reconcile] -- "LIST recent prefixes" --> s3
    rec -- "INSERT missing rows" --> db
    worker[register_worker] -- "poll uploaded" --> db
```

`outbox`: the database row and the message can no longer disagree, but the database is back on the write path.

```mermaid
flowchart LR
    edge[producer] -- POST --> gw[outbox_gateway]
    gw -- "1 PUT" --> s3[(S3 outbox-raw)]
    gw -- "2 one transaction: INSERT outbox row" --> db[(SQLite outbox)]
    relay[relay] -- "unsent rows" --> db
    relay -- "send, then mark sent" --> q[[SQS outbox-events]]
    q --> worker[worker-outbox]
    worker -- GET --> s3
```

`split`: the hot path does not wait for storage, and the archive does not wait for the hot path.

```mermaid
flowchart LR
    edge[producer] -- POST --> gw[split_gateway]
    gw -- "at once: the reading itself" --> hq[[SQS hot-events]]
    hq --> hot[hot_worker]
    gw -- "every 2 s: PUT one object" --> s3[(S3 split-archive)]
    gw -- "window closed: PUT manifest" --> s3
    arch[worker-archive] -- "LIST manifests, GET batches" --> s3
```

`edge-batch`: the edge keeps every reading on its disk until the gateway has stored the batch.

```mermaid
flowchart LR
    sensor[edge.py: one reading a second] -- "append + fsync" --> disk[(edge/ on the edge's disk)]
    disk -- "window closed: POST batch, X-Batch-Id" --> gw[edge_batch_gateway]
    gw -- "1 PUT minute/batch-id.jsonl" --> s3[(S3 edge-batch-raw)]
    gw -. "2 INSERT OR IGNORE, may fail" .-> db[(SQLite registrations)]
    gw -- "200: delete the file" --> disk
    rec[reconcile] -- "LIST recent prefixes" --> s3
    rec -- "INSERT missing rows" --> db
    worker[register_worker] -- "poll uploaded, check seq gaps" --> db
```

`ledger`: the database names each request, the queue carries it, and the status table is the ledger
a reconciler checks.

```mermaid
flowchart LR
    edge[producer] -- POST --> gw[ledger_gateway]
    gw -- "1 INSERT received, get ID" --> db[(SQLite ledger)]
    gw -- "2 PUT requests/ID" --> s3[(S3 ledger-raw)]
    gw -- "3 send ID" --> q[[SQS ledger-events]]
    q --> worker[ledger_worker]
    worker -- GET --> s3
    worker -- "skip if done; UPDATE done" --> db
    rec[ledger_reconcile] -- "rows stuck in received" --> db
    rec -- "HEAD requests/ID" --> s3
    rec -- "re-enqueue" --> q
```

`edge-ledger`: the same ledger, but the edge names the reading and the database comes after the PUT.

```mermaid
flowchart LR
    edge[producer] -- POST --> gw[edge_ledger_gateway]
    gw -- "1 PUT minute/device-run-seq" --> s3[(S3 edge-ledger-raw)]
    gw -. "2 INSERT OR IGNORE received" .-> db[(SQLite edge_ledger)]
    gw -. "3 send ID" .-> q[[SQS edge-ledger-events]]
    q --> worker[edge_ledger_worker]
    worker -- GET --> s3
    worker -- "skip if done; upsert done" --> db
    rec[edge_ledger_reconcile] -- "LIST recent prefixes" --> s3
    rec -- "record objects without a row" --> db
    rec -- "re-enqueue rows stuck in received" --> q
```

`edge-pull`: the gateway only stores; workers pull, and each keeps how far every device it owns has got.

```mermaid
flowchart LR
    edge[edge.py<br/>buffers on disk] -- "POST batch, batch ID" --> gw[edge_pull_gateway]
    gw -- "PUT received-minute/device/batch ID" --> s3[(S3 edge-pull-raw)]
    w0[edge_pull_worker 0] -- "LIST recent prefixes, own devices" --> s3
    w1[edge_pull_worker 1] -- "LIST recent prefixes, own devices" --> s3
    w0 -- "processed_batches, device_progress" --> db[(SQLite)]
    w1 -- "processed_batches, device_progress" --> db
```

## Requirements

- [uv](https://docs.astral.sh/uv/)
- `sqlite3` (for `make status`; macOS ships it)

## Running

```sh
make install
make server            # terminal 1: moto on localhost:5055
make init              # create buckets, queues, the S3 notification and state.db
```

Then start the pieces of the pattern you want and send readings:

| Pattern | Start | Send |
| --- | --- | --- |
| `notify` | `make worker-notify` | `make send PATTERN=notify` |
| `gateway` | `make gateway` and `make worker-gateway` | `make send PATTERN=gateway` |
| `list` | `make worker-list` | `make send PATTERN=list` |
| `register` | `make register-gateway`, `make worker-register` and `make reconcile` | `make send PATTERN=register` |
| `enqueue` | `make enqueue-gateway`, `make worker-enqueue` and `make enqueue-reconcile` | `make send PATTERN=enqueue` |
| `idempotent` | `make idempotent-gateway`, `make worker-register` and `make reconcile` | `make send PATTERN=idempotent` |
| `spool` | `make spool-gateway` and `make worker-register` | `make send PATTERN=spool` |
| `batch` | `make batch-gateway` and `make worker-batch` | `make send PATTERN=batch` |
| `presign` | `make presign-gateway`, `make worker-register` and `make reconcile` | `make send PATTERN=presign` |
| `outbox` | `make outbox-gateway`, `make relay` and `make worker-outbox` | `make send PATTERN=outbox` |
| `split` | `make split-gateway`, `make worker-hot` and `make worker-archive` | `make send PATTERN=split` |
| `ledger` | `make ledger-gateway`, `make worker-ledger` and `make ledger-reconcile` | `make send PATTERN=ledger` |
| `edge-ledger` | `make edge-ledger-gateway`, `make worker-edge-ledger` and `make edge-ledger-reconcile` | `make send PATTERN=edge-ledger` |
| `edge-batch` | `make edge-batch-gateway`, `make worker-register` and `make reconcile` | `make edge` (runs 2 edges for 35 s; `ARGS="--devices 3 --seconds 120"`) |

| `edge-pull` | `make edge-pull-gateway` and `make worker-edge-pull` (two workers: `ARGS="--workers 2 --index 0"` and `--index 1`; `--max-batches` caps a scan) | `make edge-pull` (same `ARGS` as `make edge`) |

`register`, `idempotent`, `spool`, `presign` and `edge-batch` share `make worker-register` and `make reconcile`.

`make send` sends 3 readings from each of 2 sensors; the sensors of a round send at the same time,
as separate edges would. Change that with `ARGS="--devices 5 --count 10 --interval 0.2"`.
`--retries 3` resends after an error, as an edge would. `make duplicates BUCKET=...` counts
readings stored more than once. `make status` counts rows in the database.

moto keeps everything in memory, so run `make init` after every `make server`.

## Experiment: the database goes down

`make db-outage` holds an exclusive lock on `state.db` for 10 seconds, which stands in for an
RDB outage. Start every worker and the gateway, run `make db-outage`, and send with each
pattern while it holds the lock:

```
== send notify (during outage)
sent sensor-1 #0 -> s3://notify-raw/sensor-1/083333-0000.json
sent sensor-1 #1 -> s3://notify-raw/sensor-1/083333-0001.json
== send gateway (during outage)
FAILED sensor-1 #0: 503 {"error": "database error: database is locked"}
FAILED sensor-1 #1: 503 {"error": "database error: database is locked"}
== send list (during outage)
sent sensor-1 #0 -> s3://list-raw/2026/12/14/0833/sensor-1-083340-0000.json
sent sensor-1 #1 -> s3://list-raw/2026/12/14/0833/sensor-1-083340-0001.json
== send register (during outage)
sent sensor-1 #0 -> request_id 18f112069d731be857bb395c registered=False
sent sensor-2 #0 -> request_id 18f112071b129fd81becff24 registered=False
```

The register gateway, reconciler and worker log this during and after the lock:

```
stored request_id 18f112069d731be857bb395c; registration deferred: database is locked
stored request_id 18f112071b129fd81becff24; registration deferred: database is locked
  database error: database is locked; retrying
  recovered s3://register-raw/2026/12/14/0839/18f112069d731be857bb395c.json
  recovered s3://register-raw/2026/12/14/0839/18f112071b129fd81becff24.json
  processed s3://register-raw/2026/12/14/0839/18f112069d731be857bb395c.json: {"device": "sensor-1", ...}
  processed s3://register-raw/2026/12/14/0839/18f112071b129fd81becff24.json: {"device": "sensor-2", ...}
```

- **gateway**: ingestion stops. The readings never reach S3, and it is up to the client to keep and resend them.
- **notify**: the PUTs succeed. The worker fails while the lock is held, so it leaves the messages on the
  queue; SQS redelivers them, and they are processed once the database is back.
- **list**: the PUTs succeed. The worker fails to record progress, retries on its next scan, and catches up.
- **register**: the PUTs succeed and the gateway answers `202` with `registered: false`. Once the lock is
  gone, the reconciler inserts the missing rows and the worker processes them.
- **enqueue**: the gateway never touches the database, so sends succeed with `enqueued=True`. The worker
  fails to check the processed keys while the lock is held, leaves the messages, and processes them on redelivery.

The newer patterns, sent one at a time during a lock:

```
== idempotent (database locked)
sent sensor-1 #0 -> s3://idempotent-raw/2026/12/14/0900/sensor-1-090021-000000.json registered=False
== spool (database locked)
sent sensor-1 #0 -> spool_id 18f113223c4e4d98b77d6e6d
== batch (database locked)
sent sensor-1 #0 -> window 2026/12/14/085920
== presign (database locked)
sent sensor-1 #0 -> uploaded 2026/12/14/0859/18f11322ea7c0a40d0a82081.json registered=False
== outbox (database locked)
FAILED sensor-1 #0: 503 {"error": "database error: database is locked"}
```

- **idempotent** and **presign**: stored; the reconciler registers them once the lock is gone.
- **spool**: answered from local disk. The uploader logs `failed: database is locked; keeping it in spool/`
  and uploads the file once the lock is gone.
- **batch**: does not use the database to accept or to track, only to remember which windows were processed.
- **outbox**: answers `503`, like `gateway`. Worse, the PUT came first, so the object is in S3 with no
  outbox row: after the run, `outbox-raw` held 6 objects and the `outbox` table 5 rows.

In `gateway` and `outbox` the database decides whether data is accepted; everywhere else it only slows processing down.

## Experiment: the response gets lost

`DROP_RESPONSE_RATE=0.5` makes a gateway store the reading and then close the connection without
answering, half of the time. The edge cannot tell that from a failure, so it resends. Start the
`register` and `idempotent` gateways with it, send with `--retries 3`, and count copies:

```sh
DROP_RESPONSE_RATE=0.5 make register-gateway
DROP_RESPONSE_RATE=0.5 make idempotent-gateway
make send PATTERN=register ARGS="--retries 3"
make send PATTERN=idempotent ARGS="--retries 3"
make duplicates BUCKET=register-raw
make duplicates BUCKET=idempotent-raw
```

```
register-raw: 11 objects, 11 readings, 6 distinct, 4 stored more than once
  sensor-1 run 085852 seq 0: 3 copies
  sensor-1 run 085852 seq 1: 2 copies
  sensor-2 run 085852 seq 0: 2 copies
  sensor-2 run 085852 seq 2: 2 copies
idempotent-raw: 10 objects, 10 readings, 10 distinct, 0 stored more than once
```

When the gateway makes the ID, every resend is a new object. When the edge makes it, a resend
overwrites the same key and the registration is ignored as a repeat.

## Experiment: the queue goes down

`make queue-outage` deletes the `enqueue-events` queue for 10 seconds and then creates it again,
which stands in for a queue outage. Start the enqueue gateway, worker and reconciler, run
`make queue-outage`, and send while the queue is gone:

```
sent sensor-1 #0 -> s3://enqueue-raw/2026/12/14/0846/18f112730e5804d802fbd624.json enqueued=False
sent sensor-1 #1 -> s3://enqueue-raw/2026/12/14/0846/18f1127321c5d9a0a1c537cf.json enqueued=False
```

The gateway, reconciler and worker log:

```
stored 2026/12/14/0846/18f112730e5804d802fbd624.json; enqueue failed: An error occurred (AWS.SimpleQueueService.NonExistentQueue) ...
  queue error: An error occurred (AWS.SimpleQueueService.NonExistentQueue) ...; retrying
  re-enqueued s3://enqueue-raw/2026/12/14/0846/18f112730e5804d802fbd624.json
  re-enqueued s3://enqueue-raw/2026/12/14/0846/18f1127321c5d9a0a1c537cf.json
  processed s3://enqueue-raw/2026/12/14/0846/18f112730e5804d802fbd624.json: {"device": "sensor-1", "seq": 0, ...}
  processed s3://enqueue-raw/2026/12/14/0846/18f1127321c5d9a0a1c537cf.json: {"device": "sensor-1", "seq": 1, ...}
```

The data was stored all along; only the notice that it exists was lost, and the reconciler
made it up from a listing. A gateway that crashes between the PUT and the send leaves the same gap.

## Experiment: beacons within seconds, archive in windows

Start the split gateway and both workers and send `ARGS="--devices 3 --count 3"`. The hot worker
handles each reading within tens of milliseconds:

```
  beacon sensor-2 #0: 24.5 (handled 11 ms after the gateway got it)
  beacon sensor-3 #0: 19.1 (handled 18 ms after the gateway got it)
  beacon sensor-1 #0: 23.4 (handled 19 ms after the gateway got it)
  ...
```

while the archive is complete per window only after the window closes (10 s windows, 2 s flushes):

```
  stored 3 readings -> s3://split-archive/2026/12/14/090320/18f1135aee82136839087690.jsonl
  stored 3 readings -> s3://split-archive/2026/12/14/090320/18f1135b668480d059378b4f.jsonl
  closed window 2026/12/14/090320: 6 readings in 2 objects
  processed window 2026/12/14/090320: 6 readings in 2 objects (ok)
```

With the hot queue gone, the reading is still archived and the gateway answers `202` with `hot=False`:

```
sent sensor-1 #0 -> hot=False archived in window 2026/12/14/090340
```

## Experiment: the edge buffers

`make edge` runs edges that take one reading a second and send one batch per 10 s window
(`EDGE_WINDOW_SECONDS`; a real edge would use 60). Each reading is appended to a file under
`edge/<device>/` and fsynced; the file is deleted only after the gateway answers `200`.
The worker prints how many readings each batch holds and whether the sequence numbers have gaps.

Stop the gateway for about 17 s while the edges run. The edges keep their files and catch up:

```
sensor-1: sending sensor-1-20261214090610 failed: <urlopen error [Errno 61] Connection refused>; keeping it
...
sensor-2: sent sensor-2-20261214090610 (10 readings) -> 2026/12/14/0906/sensor-2-20261214090610.jsonl registered=True
sensor-1: sent sensor-1-20261214090610 (10 readings) -> 2026/12/14/0906/sensor-1-20261214090610.jsonl registered=True
sensor-2: sent sensor-2-20261214090620 (10 readings) -> 2026/12/14/0906/sensor-2-20261214090620.jsonl registered=True
```

```
  processed s3://edge-batch-raw/2026/12/14/0906/sensor-1-20261214090610.jsonl: 10 readings, seq 23-32, no gaps
  processed s3://edge-batch-raw/2026/12/14/0906/sensor-1-20261214090620.jsonl: 10 readings, seq 33-42, no gaps
```

Stopping `make edge` mid-window and starting it again sends the leftover file, and the sequence
numbers continue, because both live on the edge's disk.

With `DROP_RESPONSE_RATE=0.5 make edge-batch-gateway`, half the batches are stored without an answer
and sent again; they land on the same key:

```
stored 2026/12/14/0907/sensor-1-20261214090710.jsonl; dropping the response
stored 2026/12/14/0907/sensor-1-20261214090710.jsonl; dropping the response
stored 2026/12/14/0907/sensor-1-20261214090710.jsonl (10 readings)
edge-batch-raw: 20 objects, 162 readings, 162 distinct, 0 stored more than once
```

## Experiment: the ledger design under failure

`ledger` follows a common proposal: the database assigns the request ID, the gateway stores the object
under that ID and then sends the ID to a queue, and the consumer processes it and sets the status to `done`.
Run `make ledger-gateway`, `make worker-ledger` and `make ledger-reconcile`.

The database locked (`make db-outage`): the gateway cannot get an ID, so it refuses the reading.

```
FAILED sensor-1 #0: 503 {"error": "database error: database is locked"}
```

The queue gone (`make queue-outage QUEUE=ledger-events`): the reading is stored and answered with
`202`; the reconciler finds the rows stuck in `received`, checks the objects exist, and re-enqueues them.

```
sent sensor-1 #0 -> request_id 6 queued=False
sent sensor-2 #0 -> request_id 5 queued=False
  request 5: stuck in 'received', re-enqueued
  request 6: stuck in 'received', re-enqueued
  processed s3://ledger-raw/requests/00000005.json: {"device": "sensor-2", ...}
  processed s3://ledger-raw/requests/00000006.json: {"device": "sensor-1", ...}
```

The gateway dies after the PUT and before the send (`CRASH_AFTER_PUT_RATE=0.5 make ledger-gateway`,
then `make send PATTERN=ledger ARGS="--devices 3 --count 2 --retries 3"`). The edge gets no answer and
resends, and every resend is a new ID. The reconciler then rescues every orphan, so each copy is processed:

```
request 7: stored, then crashed before enqueueing
request 9: stored, then crashed before enqueueing
...
  request 7: stuck in 'received', re-enqueued
  request 9: stuck in 'received', re-enqueued
...
ledger-raw: 20 objects, 20 readings, 12 distinct, 4 stored more than once
  sensor-1 run 092736 seq 1: 2 copies
  sensor-2 run 092736 seq 0: 4 copies
  sensor-2 run 092736 seq 1: 3 copies
  sensor-3 run 092736 seq 0: 3 copies
ledger|done|20
```

In this run 6 readings became 14 objects and all 14 were processed; `sensor-2 #0` was processed four
times, although the edge gave up on it after its third resend and counted it as failed.

## Experiment: the edge buffers, the worker pulls

`edge-pull` is `edge-batch` without the gateway's database write. The gateway PUTs the batch under the
minute it received it and answers. Workers list the recent prefixes, take the devices assigned to them
(`--workers`, `--index`), process up to `--max-batches` a scan, and record two things: the batch IDs they
have processed, and per device the last sequence number processed without a gap. Run
`make edge-pull-gateway` and two workers, then `make edge-pull ARGS="--devices 4 --seconds 45"`.

Answers dropped (`DROP_RESPONSE_RATE=0.3 make edge-pull-gateway`): the edges resent five batches; each
landed in the same minute, so on the same key, and each batch was processed once by its worker.

```
sensor-4: sending sensor-4-20261214100440 failed: Remote end closed connection without response; keeping it
sensor-4: sending sensor-4-20261214100440 failed: Remote end closed connection without response; keeping it
sensor-4: sent sensor-4-20261214100440 (10 readings) -> 2026/12/14/1004/sensor-4/sensor-4-20261214100440.jsonl
...
16 objects, 16 distinct batch IDs
device_progress|sensor-1|35   (and 35 for the other three)
```

The gateway down for 75 s while the edges keep recording: the edges keep their files, and after the restart
the backlog lands under the minute it arrived, so the listing sees it however old its windows are.

```
  75 sensor-1: sending sensor-1-20261214100540 failed: <urlopen error [Errno 61] Connection refused
   1 sensor-1: sent sensor-1-20261214100540 (10 readings) -> 2026/12/14/1007/sensor-1/sensor-1-20261214100540.jsonl
   ...
  processed sensor-1-20261214100540: 10 readings, seq 47-56
  ...
  processed sensor-1-20261214100720: 10 readings, seq 147-156
device_progress|sensor-1|156   (and 156 for the other three)
```

The edge loses batches before sending them (`LOSE_BATCH_RATE=0.2`): progress stops at the first gap of
each device and the worker names the missing sequence numbers, while later batches are still processed.

```
sensor-3: lost sensor-3-20261214100730 before sending it
  sensor-3: progress held at seq 156; seq 157-164 missing so far
  processed sensor-3-20261214100750: 3 readings, seq 165-167
device_progress|sensor-1|197
device_progress|sensor-2|164
device_progress|sensor-3|156
device_progress|sensor-4|167
```

`sensor-1` lost its last batch (`100830`) and still shows 197: a gap shows only once a later batch arrives.

## Experiment: the ledger with the edge's ID

`edge-ledger` changes two things in `ledger`. The key comes from the edge, as in `idempotent`, and the file
name part of it is the request ID. The gateway stores the object first; the row and the message come after
it, and either may fail. Run `make edge-ledger-gateway`, `make worker-edge-ledger` and
`make edge-ledger-reconcile`, then run the same three failures.

The database locked (`make db-outage`): the reading is stored and answered with `202` and
`recorded=False queued=True`. The worker cannot write `done` while the lock holds, so the message comes
back and is processed once the lock is gone; the missing row is filled in then.

The queue gone (`make queue-outage QUEUE=edge-ledger-events`): `recorded=True queued=False`; the reconciler
finds the rows stuck in `received` and re-enqueues them, as in `ledger`.

The gateway dies after the PUT, before the row and the message
(`CRASH_AFTER_PUT_RATE=0.5 make edge-ledger-gateway`, then
`make send PATTERN=edge-ledger ARGS="--devices 3 --count 2 --interval 0.3 --retries 3"`):

```
sent sensor-1 #0 -> sensor-1-093102-000000 recorded=True queued=True
...
FAILED sensor-3 #1: Remote end closed connection without response; resending
FAILED sensor-3 #1: Remote end closed connection without response; resending
FAILED sensor-3 #1: Remote end closed connection without response; resending
FAILED sensor-3 #1: Remote end closed connection without response
  sensor-3-093102-000001: object without a row, recorded
  sensor-3-093102-000001: stuck in 'received', re-enqueued
  processed s3://edge-ledger-raw/2026/12/14/0931/sensor-3-093102-000001.json
edge-ledger-raw: 13 objects, 13 readings, 13 distinct, 0 stored more than once
edge_ledger|done|13
```

Four crashes on the same reading wrote the same key four times, so 6 readings stayed 6 objects (13 in
the bucket with the earlier runs). The edge gave up on `sensor-3 #1`, but the object was in storage, so the
reconciler gave it a row and a message and it was processed once. Compare `ledger`, where the same
failures turned 6 readings into 14 objects.

## Things to notice

- **Every design processes at least once, not exactly once.** Workers process first and then record the key.
  A crash between the two processes the object again, so processing must tolerate repeats.
- **Keys must not be reused.** Workers skip keys they have already processed, so an overwrite under the same
  key is silently skipped. The producer puts a run ID in every key for this reason.
- **gateway has a gap of its own.** If the gateway dies after `INSERT` and before the PUT, a `pending` row
  points at nothing. If it dies after the PUT and before `UPDATE`, the object exists but is never processed.
  Both need a reconciliation job that compares the table with the bucket.
- **list only sees recent prefixes.** The worker rescans the last `LOOKBACK_MINUTES` (default 2). An object
  written under an older minute prefix, for example by a device that buffered readings and set the time
  itself, is never seen. Keys built from the time the server received the object avoid that.
- **register keeps per-request rows without putting the database in the write path.** Two things make
  that work. The gateway makes the request ID itself (time-sortable, from the clock plus random bits), so
  it does not need the database to name the object. And the ID is part of the key, so the reconciler can
  rebuild a missing row from a listing alone. If the ID came from the database, as in `gateway`, an
  object stored during an outage would have no ID to register.
- **The reconciler covers a missing `INSERT`, nothing more.** It rescans the last `LOOKBACK_MINUTES`, like
  the list worker, so a row missing for longer than that (a reconciler that was down for the whole
  window, say) is never recovered; a periodic full listing would close that gap. A failed PUT is
  answered with `503` and, as in `gateway`, the client has to resend it.
- **enqueue moves the queue into the write path in place of the database.** A send that fails does not
  lose data, but it does lose the notice, so the reconciler is required, not optional. It waits
  `GRACE_SECONDS` (default 15) before resending, so objects still on their way through the queue are left
  alone; a resend that races a slow message only means a duplicate, which the worker skips by key.
  Deleting a queue also drops its messages, so in this experiment the queue is empty when it goes away.
- **idempotent keys come only from the edge.** Even the time prefix is the edge's `measured_at`, so a
  resend a minute later still lands on the same key. The edge's sequence numbers also show readings
  that never arrived at all, which nothing on the server side can see.
- **spool moves "reliably accepted" onto the gateway's disk.** It keeps answering while S3, the queue and
  the database are all down, but a lost disk loses what is still in `spool/`, and the gateway can no longer
  be replaced freely. The key is fixed when the file is spooled, so a retried upload overwrites itself.
- **batch holds each request until its batch is stored** (up to `FLUSH_SECONDS`, 2 s). Answering
  earlier would make the gateway's memory the only copy. The manifest is written by the gateway that
  wrote the batches, so several gateways would each need their own manifests per window.
- **presign takes the gateway off the data path but needs a completion signal.** Storage without
  notifications cannot say an upload finished, so the client calls `/complete` and the reconciler catches
  the clients that never do (`ARGS="--skip-complete"`).
- **outbox fixes a different problem.** It makes the database rows and the queue message agree, but the
  object store is outside the transaction, so a failed commit after the PUT leaves an object nobody knows
  about, and the database is on the write path again.
- **split decides per path what "done" means.** The hot path is best effort and fast: the reading
  travels in the message, so it never waits for storage, and a beacon that misses its moment is stale
  anyway. The archive is the record and must not lose anything, so the gateway still answers only after
  the batch is stored (up to 2 s). If the edge must hear back faster, the archive needs a durable buffer
  that answers sooner, such as `spool` or a stream. Here every reading takes both paths; a real gateway
  would route by kind and archive the beacons as well.
- **edge-batch puts the first durable copy on the edge, which has to keep it anyway.** An edge that
  resends after errors already needs local storage; batching only lets it keep a window's worth before
  sending. The server sees one object and one row per device per window instead of one per reading, the
  batch ID makes resends harmless, and the sequence numbers show any reading lost on the way. The cost is
  latency: a reading reaches storage only after its window closes, so readings that must be handled
  within seconds need a separate path, as in `split`. The edge's disk becomes part of the system: it must
  hold a backlog for as long as the gateway can be unreachable.
- **The ledger is worth having; the ID it hands out is not.** A status table lets a reconciler find
  unprocessed requests without listing the bucket, which is the real strength of `ledger`. But because the
  ID comes from the database before the PUT, the database is on the write path, and a resend after a lost
  answer is a new request: the ledger then faithfully tracks, and the reconciler faithfully processes, every
  copy. The ledger cannot tell copies apart; only an ID from the edge can. Setting `done` after processing
  also means a failure between the two processes the object again on redelivery.
- **edge-ledger shows the ledger is optional.** With the ID from the edge, the row is a record of what
  storage already holds, not a permit to store it: `INSERT OR IGNORE` makes resends harmless and the
  database can be down without refusing readings. But a row that may fail is a row nothing depends on:
  the listing reconciler is what guarantees processing, so the ledger is an index that can be rebuilt,
  kept only if something needs to look up one request.
- **edge-pull keeps state only where the worker needs it.** The worker records what it processed; the
  gateway records nothing. Because the worker pulls, it chooses how much to take per scan and how many
  workers share the devices. Keys use the received minute, so the listing finds batches an edge held
  for a long time (`edge-batch` keys use the edge's window and rely on the gateway's row instead), and a
  batch resent in a later minute is a second object that the worker skips by batch ID. The per-device
  sequence number tells how far each device has got and where readings went missing, in one row per
  device; a device's last batch is only seen missing when the next one arrives.
- **moto is a mock.** It mimics the S3 and SQS APIs, not their delivery guarantees.
