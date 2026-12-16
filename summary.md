# Summary: storing sensor data and knowing how far it has been processed

What the examples in this repository show, put together. Numbers marked *measured* come from the
experiments in the example READMEs; everything runs locally, so they show behaviour, not capacity.

## 1. The problem

Edge computers send readings. Every reading must be stored, and then processed, and someone must be able
to say how far processing has got. Whatever the transport (REST, MQTT, Kafka), the problem splits in two:

- **Storing**: where is the first copy that survives a crash, and what does the answer to the edge mean?
- **Processing**: how does a worker find new data, and how does it know what it has already done?

```mermaid
flowchart LR
    edge[Edge] -- "REST / MQTT / Kafka" --> door[Front door]
    door --> durable[(First durable copy)]
    durable -- "batches" --> s3[(Object storage<br/>the record)]
    s3 --> worker[Worker]
    worker -- "how far?" --> progress[(Progress)]
    durable -. "real-time path" .-> hot[Real-time consumer]
```

## 2. Data profile

Most choices below are settled by what arrives and how often. None of this was measured here; the
figures are an example that shows the arithmetic.

| Property | What to find out | What it decides |
| --- | --- | --- |
| **Shape of a reading** | a few scalar values, or a waveform, image or file | small readings must be batched; large ones can be stored one object each |
| **Size per reading** | bytes, with keys and timestamps | volume, batch size, database row size |
| **Sending interval** | every second, every minute, every hour | readings per second, how long a batch takes to fill |
| **Regular or by event** | fixed interval, on change, alarms | whether the average rate says anything about the peak |
| **Load variability** | how far the rate swings (standard deviation, coefficient of variation), how high peaks go (peak-to-average ratio, p95 / p99 rate per second), how often they come, how long they last, how fast they rise; causes such as backlog resent after an outage, devices sending in step, alarm storms, fleet growth | peak write rate, buffer and edge disk size, whether autoscaling keeps up |
| **Device count** | now and in a few years | volume |
| **Latency needed** | seconds, minutes or hours until someone uses a reading | whether a separate real-time path is needed |
| **Retention** | how long readings are kept, and how often old ones are read | database or object storage as the base |
| **Identity** | device ID and sequence number on every reading | harmless resends, visible gaps, watermarks |

Volume follows from three numbers: readings per second = devices / interval, and bytes per day =
readings per second × 86,400 × bytes per reading. For example, 10,000 devices sending 200 bytes every
10 seconds:

- 1,000 readings per second, 86.4 million a day;
- about 17 GB a day raw, about 6.3 TB a year before compression and replicas;
- one object per reading: 86.4 million PUT requests a day, about USD 430 a day at USD 0.005 per 1,000
  requests;
- one object per device every 10 minutes (60 readings, 12 KB): 1.44 million requests a day;
- one object per minute for all devices, combined in a buffer (60,000 readings, 12 MB): 1,440 requests a day;
- after a one-hour outage, every device resends 360 readings: 3.6 million on top of the normal rate.

The average rate sizes storage; the peaks size the front door and the database. How high a peak goes
matters less than how long it lasts and how often it comes. A short, high peak can wait in a buffer
while the back end runs at the average rate. A long one has to be worked off, so the buffer must hold it
or the back end must scale. One that comes every day is the normal load, not an exception.

## 3. Storing: the first durable copy

The answer the edge gets is only worth as much as the copy behind it. Until that copy exists, the
sender has to keep the data itself. Object storage need not be on the write path at all: a database that
stores the readings, such as a distributed SQL database or the time series database below, can be the
first copy, with object storage only as a later archive.

| First durable copy | Example | What the answer means | Measured |
| --- | --- | --- | --- |
| Edge disk | `edge-batch`, `edge-pull` | the edge deletes its file only after the batch is stored | gateway down 75 s: nothing lost, sequence numbers continuous |
| Gateway disk | `spool` | on one server's disk | keeps answering with S3, queue and database down |
| Broker | `mqtt-ingest` | QoS 1 PUBACK: in the broker's memory | `kill -9` of the broker lost acknowledged readings |
| Log | `log-first-nats` (Kafka stand-in) | written to the stream | consumers resume where they stopped |
| Time series database | `tsdb-iceberg` | vmagent has it, then VictoriaMetrics | VictoriaMetrics down 20 s: no gaps, no duplicates |
| Object storage, each reading PUT as it arrives | `notify`, `list`, `idempotent` | stored | not measured: no buffer in front, so nothing to take down |
| Object storage, behind a request-ID row | `gateway`, `ledger` | the database row (ID and status only, no readings), the object (and message) written | database locked: readings refused with `503` |
| Database holding the readings themselves (TiDB, PostgreSQL) | none yet | committed (and replicated, in a distributed database) | not measured |

Object storage priced per request makes one object per reading too expensive at volume, so readings
are batched before they reach it. MQTT and Kafka then end up in the same shape as `edge-pull`: a buffer
in front, batches written to object storage, and workers that pull. What differs is where the buffer
lives and how durable it is.

```mermaid
flowchart LR
    subgraph rest["REST (edge-pull)"]
        e1[Edge disk] --> g1[Gateway] --> s1[(Object storage)]
    end
    subgraph mqtt["MQTT"]
        e2[Edge] --> b2[Broker] --> k2[Sink, batches] --> s2[(Object storage)]
    end
    subgraph log["Kafka / NATS"]
        e3[Edge] --> l3[(Log)] --> a3[Archiver, batches] --> s3[(Object storage)]
    end
```

### A database or object storage as the base

A database that scales writes, such as TiDB, is a good candidate for holding the readings themselves.
Each commit is replicated, SQL and transactions work on any columns, a primary key of device and
sequence number makes the watermark a query, and a change feed (TiCDC) can feed processing at least once.
Storing then needs no second write that can disagree with the first.

Its cost grows with both the data kept (three replicas on SSD) and the peak write rate (nodes sized for
every row). Object storage is far cheaper per GB and, with batches, needs few requests. So the volume
decides which one is the base:

- **Moderate volume**: the database is the base. It keeps a recent period, for example a year, in
  monthly partitions; each closed month is exported to object storage (Iceberg), checked against the
  source, and only then dropped. The export watermark is committed with the data, as in `tsdb-iceberg`.
- **Very large volume**: object storage is the base and holds every reading, written in batches
  (`edge-pull`, a log, a sink). The database or time series database holds only what must be queried
  fast, such as recent days or aggregates, as a copy built from the record.

```mermaid
flowchart LR
    subgraph moderate["Moderate volume: database first"]
        e1[Edge] --> d1[(TiDB<br/>recent year)]
        d1 -- "closed months, then DROP" --> s1[(Object storage<br/>archive)]
    end
    subgraph large["Very large volume: object storage first"]
        e2[Edge] -- batches --> s2[(Object storage<br/>every reading)]
        s2 -- "recent or aggregated" --> d2[(TiDB / TSDB<br/>fast queries)]
    end
```

Where the line falls depends on the device count, the sending interval, the bytes per reading, the
retention and the provider's prices (see 2. Data profile); none of these were measured here. Points
still to check for TiDB: write hotspots with keys that only grow, such as time (`AUTO_RANDOM` or key
design), the operating cost of running PD, TiKV and TiDB, and whether a managed offering exists on the
target cloud.

## 4. Constraints

The design is a trade between these. Each one moves the buffer, the batch size or the processing unit.

| Constraint | What it pushes towards |
| --- | --- |
| **Data volume** | batches instead of one object (and one database row) per reading |
| **Load variability** | a buffer in front (edge disk, spool, broker, log) that absorbs peaks so the back end is sized for the average; otherwise everything sized for the peak. Spread resends with jitter and rate limits, and answer `429` / `503` so the edge waits |
| **Real-time needs** | a separate path that does not wait for a batch (`split`, a stream, a time series database); batches only for the archive |
| **Money** | fewer requests (batches; object storage and queues are often priced per request, LIST included), cheaper storage, less data transfer |
| **Operating cost** | fewer moving parts; managed or single-binary components; no reconciler that someone has to watch |
| **Acceptable loss** | where the first durable copy is, and whether the edge keeps data until it is stored |
| **Duplicates and order** | IDs from the edge (device, sequence number) so resends are harmless and gaps are visible; processing that tolerates repeats |
| **Late data and clocks** | keys by received time so listings find late batches; watermarks with a lag; re-processing a closed window |
| **Edge resources** | disk to hold a backlog for as long as the server can be unreachable; power loss; intermittent links |
| **Failure domains** | which component may be down without refusing data (only designs with the database first refused, *measured*) |
| **How the data is read later** | per-reading queries suit a time series database; analysis suits columnar files (Iceberg / Parquet) |
| **Platform features** | storage without event notifications rules out `notify`; available managed queues, streams, catalogs |
| **Security** | credentials on the edge (presigned URLs move them to the gateway); who may write where |

Real time and per-request pricing pull against each other: real time wants every reading sent at once,
the price wants few large writes. The way out is to not send real-time readings through object storage.

```mermaid
flowchart TD
    q1{"Needed within seconds?"} -- yes --> hot["Real-time path: queue, stream or TSDB<br/>per reading"]
    q1 -- no --> batch["Batch on the edge or in a buffer"]
    hot --> archive["Archive in batches as well"]
    batch --> s3[(Object storage)]
    archive --> s3
```

## 5. Processing: knowing how far it has got

Every way below delivers at least once. A crash between processing and recording means processing again,
so processing must tolerate repeats.

| Way | Example | Tracks | Weak spot |
| --- | --- | --- | --- |
| Notifications the platform promises at least once | `notify` (S3 → SQS), `s3-sqs-moto` | nothing of its own; failures go to a DLQ | needs storage that sends events |
| Listing plus a processed record | `list`, `edge-pull` | processed keys or batch IDs | only sees the lookback; keys must use the received time |
| Log offsets | `log-first-nats` | one offset per consumer | needs a log in front |
| Queries or a change feed on the database | none yet (for example TiCDC on TiDB) | a time or sequence watermark, or the feed's own position | not measured; a change feed delivers at least once, like notifications |
| Watermarks | `edge-pull` (per device), `tsdb-iceberg` (per time window) | one row per device, or one table property | the last batch is seen missing only when the next arrives; late data needs a re-export |
| A row per stored object | `register`, `ledger`, `edge-ledger` | one row per object | grows with objects; a reconciler is still needed |

```mermaid
flowchart LR
    subgraph notify["Notifications"]
        n1[(Storage)] -- event --> n2[[Queue]] --> n3[Worker]
    end
    subgraph pull["Listing + processed record"]
        p1[Worker] -- LIST --> p2[(Storage)]
        p1 --> p3[(Processed IDs,<br/>progress per device)]
    end
    subgraph offsets["Log offsets"]
        o1[(Log)] --> o2[Consumer] -- commit offset --> o1
    end
```

A watermark answers "how far" in one row per device: the last sequence number processed without a gap.
Where it stops is where readings are missing (*measured*: a lost batch held progress and named the
missing sequence numbers, while later batches were still processed).

## 6. Why a request ID per stored object is hard

The proposal: the database hands out a request ID, the gateway stores the object under it, sends the ID
to a queue, and the consumer processes it and marks it done (`ledger`).

- **Accepting stops with the database.** The gateway needs the ID before it can store anything; with the
  database locked it refused readings (*measured*).
- **Resends become new requests.** An edge that never got its answer resends, and gets a new ID: 6
  readings became 14 objects, all processed (*measured*). Only an ID from the edge stops that.
- **Fixing it makes the database optional.** With the edge's ID and the PUT first (`edge-ledger`), the row
  may fail, and the listing reconciler is what guarantees processing. A row that may fail is a row nothing
  depends on.
- **The processing unit is tied to the storage unit.** One row and one message per object. Processing
  many at once means dropping the per-ID messages and claiming rows in batches from the table, and the
  row count still grows with the objects.

Tracking per device and sequence number (`edge-pull`) gives the same answer, how far and what is missing,
in one row per device, with nothing added to the write path.

## 7. Where each example fits

| Example | Storing | Processing |
| --- | --- | --- |
| [s3-sqs-moto](python/s3-sqs-moto) | object storage that notifies | at-least-once notifications, DLQ |
| [object-ingest-patterns](python/object-ingest-patterns) | fifteen ways, from database first to the edge's disk | notifications, listing, rows per object, watermarks |
| [mqtt-ingest](python/mqtt-ingest) | MQTT broker, then batches | rows per batch |
| [log-first-nats](python/log-first-nats) | a log (Kafka stand-in), then batches | log offsets, replay |
| [tsdb-iceberg](python/tsdb-iceberg) | a time series database, then Iceberg | a watermark per time window |
| [ingest-write-path-comparison](go/ingest-write-path-comparison) | a database row first, or object storage first | rows per object, inbox markers, a position over UUIDv7 markers |
