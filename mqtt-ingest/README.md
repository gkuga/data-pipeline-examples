# mqtt-ingest

MQTT as the front door instead of an HTTP gateway. Sensors publish readings to a broker; a single
sink subscribes, batches the readings and writes each batch as one object to S3, then registers it in
the database; a worker processes registered batches.

```mermaid
flowchart LR
    sensor[sensor.py] -- "publish QoS 0/1" --> broker[Mosquitto]
    broker -- "deliver; queued for the sink's session" --> sink[sink.py]
    sink -- "1 PUT batch" --> s3[(S3 mqtt-raw)]
    sink -- "2 INSERT batch" --> db[(SQLite batches)]
    sink -. "3 PUBACK after the batch is stored" .-> broker
    worker[worker.py] -- "poll registered" --> db
    worker -- GET --> s3
```

Everything runs locally: [Mosquitto](https://mosquitto.org/) is the broker,
[moto](https://github.com/getmoto/moto) plays S3 as a plain Python process, and SQLite plays the
database. No Docker, no AWS account.

## Requirements

- [uv](https://docs.astral.sh/uv/)
- Mosquitto (`/opt/homebrew/sbin/mosquitto` by default; override with `MOSQUITTO=...`)
- `sqlite3` (for `make status`; macOS ships it)

## Running

```sh
make install
make broker            # terminal 1: Mosquitto on localhost:1884, state in data/
make server            # terminal 2: moto on localhost:5056 (MOTO_PORT=... to change)
make init              # create the bucket and state.db
make sink              # terminal 3
make worker            # terminal 4
make send              # 3 readings from each of 2 sensors, QoS 1
```

`make send QOS=0` publishes with QoS 0. Change the volume with
`ARGS="--devices 5 --count 10 --interval 0.2"`. `make status` counts batches by status.
The sink stores a batch every 10 readings or 5 seconds (`BATCH_SIZE`, `BATCH_SECONDS`).

moto keeps everything in memory, so run `make init` after every `make server`.

## How it answers the design questions

| Question | Here |
| --- | --- |
| What does the ack to the device mean? | With QoS 1, the broker's PUBACK: the broker holds the reading in memory and owns delivery from then on. Not that it is on disk, and not that it is in S3. With QoS 0 there is no ack at all. |
| Where is data first made durable? | In the broker's persistence file, `data/mosquitto.db`, but only when Mosquitto saves it: on a clean shutdown and every `autosave_interval` (1800 s by default). Then in S3, once the sink's PUT succeeds. |
| Who buffers when downstream is down? | The broker. The sink connects with a fixed client id, `clean_start=False` and a session expiry of 1 hour, so its subscription outlives the connection and the broker queues QoS 1 messages for it (up to `max_queued_messages`, 1000 by default). |
| Who writes to S3? | Only the sink, one object per batch (JSON lines) under a minute prefix: `YYYY/MM/DD/HHMM/HHMMSS-<random>.jsonl`. |
| How is every object tracked? | The single writer registers what it wrote: PUT, then `INSERT INTO batches (key, count, 'registered')`. The worker reads `registered` rows and marks them `done`. No listing and no storage events are needed. |

### Ack timing in the sink

paho-mqtt 2.x supports manual acks (`manual_ack=True`, then `client.ack(mid, qos)`). The sink acks
each message only after its batch is in S3 and registered. Until then the messages stay in the sink's
session on the broker, so a sink that dies with a half-filled buffer loses nothing: the broker
redelivers to the next sink with the same client id (shown below with `kill -9`). The broker caps
unacked QoS 1 messages per client with `max_inflight_messages`, so `mosquitto.conf` raises it above
`BATCH_SIZE`; otherwise a batch could never fill.

## Experiment: the sink goes down

Start the broker, moto, `make init`, the worker and the sink once (so the broker knows its session),
then stop the sink with Ctrl-C.

**QoS 1.** With the sink down, `make send QOS=1 ARGS="--count 6 --interval 0.1"`. Every publish is
acked by the broker. Restart the sink with `make sink`:

```
== send qos 1 while the sink is down
sent sensor-1 #0 qos=1
sent sensor-2 #0 qos=1
...
sent sensor-1 #5 qos=1
sent sensor-2 #5 qos=1
-- sink 2 log
sink: batching every 10 readings or 5s
sink: connected as mqtt-sink, session present: True
stored 10 readings -> s3://mqtt-raw/2026/12/14/0840/084025-b238dedb.jsonl
stored 2 readings -> s3://mqtt-raw/2026/12/14/0840/084030-68339f11.jsonl
```

The broker kept the session and delivered all 12 readings queued while the sink was down: one batch
by count, the rest by time.

**QoS 0.** Stop the sink again, `make send QOS=0 ARGS="--count 6 --interval 0.1"`, restart the sink:

```
== send qos 0 while the sink is down
sent sensor-1 #0 qos=0
sent sensor-2 #0 qos=0
...
sent sensor-1 #5 qos=0
sent sensor-2 #5 qos=0
-- sink 3 log
sink: batching every 10 readings or 5s
sink: connected as mqtt-sink, session present: True
```

The session is there, but nothing arrives. Mosquitto does not queue QoS 0 messages for offline
clients, and the sensor got no ack, so the 12 readings are gone and nobody knows.

**Sink crash with a half-filled buffer.** With the sink running, `make send QOS=1 ARGS="--count 2 --interval 0.1"`
and `kill -9` the sink within 5 seconds, before it stores the batch. Restart it:

```
-- sink 3 log
sink: batching every 10 readings or 5s
sink: connected as mqtt-sink, session present: True
-- sink 4 log
sink: batching every 10 readings or 5s
sink: connected as mqtt-sink, session present: True
stored 4 readings -> s3://mqtt-raw/2026/12/14/0840/084056-4440eb47.jsonl
```

The killed sink had received the 4 readings but not acked them, so the broker redelivered them.

The worker saw every stored batch, once each:

```
worker: polling the batches table
  processed 2026/12/14/0840/084025-b238dedb.jsonl: 10 readings (sensor-1 seq [0, 1, 2, 3, 4], sensor-2 seq [0, 1, 2, 3, 4])
  processed 2026/12/14/0840/084030-68339f11.jsonl: 2 readings (sensor-1 seq [5], sensor-2 seq [5])
  processed 2026/12/14/0840/084056-4440eb47.jsonl: 4 readings (sensor-1 seq [0, 1], sensor-2 seq [0, 1])
```

**The broker crashes.** With the sink down, send 4 QoS 1 readings, `kill -9` the broker, restart it
with `make broker`, and start the sink: `session present: False`, and nothing is stored. The PUBACK
had been sent, but the queued messages and even the session existed only in memory; the broker had
not saved since it started. After a clean stop (Ctrl-C on `make broker`) the same steps deliver all 4.

## Things to notice

- **Delivery is at least once.** A sink that stores a batch and dies before its acks reach the broker
  gets the same messages again and stores them in a second object. Processing must tolerate repeated
  readings; `(device, seq)` identifies one.
- **A crash between PUT and register leaves an unregistered object.** It is in S3, but no row points
  at it, so the worker never sees it. A reconciler that lists the bucket and compares it with the
  `batches` table would pick it up, as in the `gateway` pattern of
  [object-ingest-patterns](../object-ingest-patterns). Only this one gap needs it: since the sink is
  the only writer, every other object is registered by construction.
- **The client id makes the sink a singleton.** A second sink with the same client id takes over the
  session and the broker disconnects the first one, which then exits without storing its buffer.
  Scaling out would take shared subscriptions (`$share/...`) and one session per sink.
- **The broker is now the buffer, and it has limits.** The session expires after 1 hour without the
  sink, `max_queued_messages` caps the queue, and what is queued is only as durable as the broker's
  last save.
- **moto is a mock.** It mimics the S3 API, not its guarantees.
