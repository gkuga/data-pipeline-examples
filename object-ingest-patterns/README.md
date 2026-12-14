# object-ingest-patterns

Five ways to make sure every object written to object storage gets processed, side by side.
They share the same storage, the same fake sensors and the same processing step; only the way
the worker finds new objects differs.

| Pattern | Write path | Where the database sits | Worker finds new objects by |
| --- | --- | --- | --- |
| `notify` | client PUTs to S3 | outside the write path (processed keys only) | SQS messages that **S3 itself** sends |
| `gateway` | client POSTs to a gateway: `INSERT request (pending)` → PUT → `UPDATE uploaded` | **inside** the write path | `uploaded` rows in the `requests` table |
| `list` | client PUTs to S3 under a minute prefix | outside the write path (processed keys only) | listing the last few minute prefixes |
| `register` | client POSTs to a gateway: PUT under a minute prefix → `INSERT registration` (allowed to fail) | outside the write path (per-request rows) | `uploaded` rows in the `registrations` table, which a reconciler fills in from listings |
| `enqueue` | client POSTs to a gateway: PUT under a minute prefix → send a message to a queue (allowed to fail) | outside the write path (processed keys only) | queue messages sent by the gateway, which a reconciler resends from listings |

`notify` needs storage that sends events, as AWS S3 does. The other four work with storage that
has none. `enqueue` is `notify` with the gateway doing what S3 does there.

Everything runs locally: [moto](https://github.com/getmoto/moto) plays S3 and SQS as a plain
Python process, and SQLite plays the database. No Docker, no AWS account.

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

`make send` sends 3 readings from each of 2 sensors. Change that with
`ARGS="--devices 5 --count 10 --interval 0.2"`. `make status` counts rows in the database.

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

In every pattern but `gateway`, the database only slows processing down; in `gateway` it decides whether data is accepted.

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
- **moto is a mock.** It mimics the S3 and SQS APIs, not their delivery guarantees.
