# log-first-nats

The "log first" architecture, the one Kafka is usually used for: sensors write to a durable
stream, processing reads the stream directly, and a separate archiver writes batches to S3.
S3 becomes the archive and data lake. It no longer needs event notifications, because tracking
what has been handled is each consumer's position in the stream, not a list of objects.

[NATS JetStream](https://docs.nats.io/nats-concepts/jetstream) stands in for Kafka here because
it is a single small binary. The ideas map one to one:

| Here | Kafka |
| --- | --- |
| stream `READINGS` on subjects `sensors.>` | topic |
| stream sequence | offset |
| durable consumer (`processor`, `archiver`) | consumer group and its committed offset |
| ack | offset commit |

```mermaid
flowchart LR
    sensor[sensor.py] -- "publish, ack = stored" --> stream[(JetStream READINGS)]
    stream -- "durable processor" --> proc[processor.py]
    stream -- "durable archiver" --> arch[archiver.py]
    arch -- "PUT batch, then ack" --> s3[(S3 stream-archive)]
    stream -. "ephemeral, from seq 1" .-> replay[replay.py]
```

Everything runs locally: nats-server is built from source into `.bin/`, and
[moto](https://github.com/getmoto/moto) plays S3 as a plain Python process. No Docker, no AWS account.

## Requirements

- [uv](https://docs.astral.sh/uv/)
- Go 1.24 or newer, to build nats-server (`make install` runs `go install` into `.bin/`)

## Running

```sh
make install           # build .bin/nats-server (v2.12.4) and the Python environment
make nats              # terminal 1: nats-server with JetStream on localhost:4223, data in .jetstream/
make s3                # terminal 2: moto on localhost:5057
make init              # create the stream and the bucket
make processor         # terminal 3
make archiver          # terminal 4
make sensor            # publish 3 readings from each of 2 sensors
make replay            # read the whole stream from the first message
```

Change what `make sensor` sends with `ARGS="--devices 5 --count 10 --interval 0.2"`. The archiver
writes a batch every `BATCH_SIZE` messages (default 10) or `BATCH_SECONDS` after the first one
(default 5). Ports are `NATS_PORT` and `MOTO_PORT` (`make nats NATS_PORT=4300`).

moto keeps everything in memory, so run `make init` after every `make s3`. The stream lives on
disk in `.jetstream/` and survives a restart of nats-server; `make clean` deletes it.

## What the ack to the sensor means

```
sent sensor-1 #0 -> stored as READINGS seq 1
sent sensor-2 #0 -> stored as READINGS seq 2
```

`js.publish` returns only after the stream has written the message to its store, and the reply
carries the stream sequence. From that point the reading is safe even if no consumer is running.
A sensor that gets no ack resends. Compare `object-ingest-patterns`, where the PUT to S3 is the
ack and something else has to find the object afterwards.

## Experiment: consumers go down

Both consumers run, the processor is stopped, more readings arrive, the processor comes back;
then the same for the archiver. Lines starting with `==` are the steps; the rest is output from the sensor:

```
== send (both running)
sent sensor-1 #0 -> stored as READINGS seq 1
...
sent sensor-2 #2 -> stored as READINGS seq 6
== stop processor
== send (processor stopped)
sent sensor-1 #0 -> stored as READINGS seq 7
...
sent sensor-2 #2 -> stored as READINGS seq 12
== start processor again, then stop archiver
== send (archiver stopped)
sent sensor-1 #0 -> stored as READINGS seq 13
...
sent sensor-2 #2 -> stored as READINGS seq 18
== start archiver again
```

The processor, first run and after the restart:

```
processor: reading durable consumer 'processor'
  processed seq 1: {"device": "sensor-1", "seq": 0, "value": 22.3, "measured_at": "2026-12-14T08:40:17+00:00"}
  ...
  processed seq 6: {"device": "sensor-2", "seq": 2, "value": 22.7, "measured_at": "2026-12-14T08:40:18+00:00"}

processor: reading durable consumer 'processor'
  processed seq 7: {"device": "sensor-1", "seq": 0, "value": 22.7, "measured_at": "2026-12-14T08:40:27+00:00"}
  ...
  processed seq 12: {"device": "sensor-2", "seq": 2, "value": 25.3, "measured_at": "2026-12-14T08:40:28+00:00"}
  processed seq 13: {"device": "sensor-1", "seq": 0, "value": 19.9, "measured_at": "2026-12-14T08:40:41+00:00"}
  ...
  processed seq 18: {"device": "sensor-2", "seq": 2, "value": 18.1, "measured_at": "2026-12-14T08:40:42+00:00"}
```

The archiver, first run and after the restart:

```
archiver: batches of 10 messages or 5s
  wrote s3://stream-archive/readings/000000000001-000000000006.jsonl (6 messages)
  wrote s3://stream-archive/readings/000000000007-000000000012.jsonl (6 messages)

archiver: batches of 10 messages or 5s
  wrote s3://stream-archive/readings/000000000013-000000000018.jsonl (6 messages)
```

- **Durable consumers resume from their last ack.** The restarted processor starts at seq 7, the
  first one it had not acked. Nothing is lost and nothing is repeated. The server keeps the position,
  so the consumer needs no database of its own.
- **Two consumers on one stream are independent.** The archiver wrote 7–12 while the processor was down,
  and the processor handled 13–18 while the archiver was down. Each has its own position.
- **The archive has no gaps.** The object keys hold the first and last stream sequence, and together they
  cover 1–18. A gap in the keys would show a missing range at a glance.

## Replaying history

`make replay` creates an ephemeral consumer that starts at the first message and does not ack:

```
replay: READINGS from the first message with an ephemeral consumer
  seq 1: {"device": "sensor-1", "seq": 0, "value": 22.3, "measured_at": "2026-12-14T08:40:17+00:00"}
  seq 2: {"device": "sensor-2", "seq": 0, "value": 21.6, "measured_at": "2026-12-14T08:40:17+00:00"}
  ...
  seq 18: {"device": "sensor-2", "seq": 2, "value": 18.1, "measured_at": "2026-12-14T08:40:42+00:00"}
```

Reading does not remove messages, so a new consumer, for example a new version of the processor or a
backfill job, can read the same history the others did. How far back depends on the stream's
retention (here: unlimited); the S3 archive keeps what the stream drops.

## Things to notice

- **The archiver is at least once.** It acks a batch only after the PUT succeeds. If it crashes between
  the two, the server redelivers the batch after the ack wait (30 s by default) and the archiver writes it
  again. Made to crash right after a PUT, then restarted:

  ```
  archiver: batches of 10 messages or 5s
    crashed after the PUT, before the ack
  archiver: batches of 10 messages or 5s
    wrote s3://stream-archive/readings/000000000023-000000000026.jsonl (4 messages)
  ```

  Because the key comes from stream sequences, the second PUT overwrites the first with the same content.
  That holds only when the redelivered batch has the same boundaries. If new messages arrive before the
  redelivery, a batch can come out as, say, 23–30 next to the old 23–26. Every line carries `stream_seq`,
  so readers of the archive can drop duplicates.
- **The processor is at least once too.** It acks after processing, so a crash in between processes a
  message again. Processing must tolerate repeats, as in the other examples.
- **The stream is now the system to keep running.** Sensors depend on it for every write, the way the
  gateway pattern depends on its database. Production setups run it as a cluster with replicas
  (JetStream `replicas: 3`, Kafka replication factor 3); this example runs one server.
- **moto is a mock.** It mimics the S3 API, not its guarantees.
