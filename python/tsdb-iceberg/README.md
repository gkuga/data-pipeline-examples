# tsdb-iceberg

A time series database as the ingest store, and object storage as the long-term store. Sensors push
samples to [vmagent](https://docs.victoriametrics.com/victoriametrics/vmagent/), which forwards them to
[VictoriaMetrics](https://docs.victoriametrics.com/victoriametrics/single-server-victoriametrics/).
An exporter takes every closed time window out of VictoriaMetrics and writes it to an
[Apache Iceberg](https://iceberg.apache.org/) table on S3. S3 needs no event notifications and nothing
tracks single objects: the unit of work is a time window, and the table records how far it has been exported.

```mermaid
flowchart LR
    sensor[sensor.py] -- "Influx line protocol, sensor timestamps" --> agent[vmagent :8431]
    agent -- "remote write, retries" --> vm[(VictoriaMetrics :8430<br/>dedup 1s)]
    agent -. "queue in .vmagent-data/" .- agent
    exp[export.py] -- "/api/v1/export, one closed window" --> vm
    exp -- "append or overwrite window + watermark, one commit" --> ice[(Iceberg table sensors.readings)]
    ice --- cat[(SQLite catalog.db)]
    ice --- s3[(S3 iceberg-warehouse)]
    query[query.py] -- scan --> ice
```

A window is closed when its end is older than `LAG_SECONDS` (default 30). Each run of `export.py` exports
every closed window after the table property `exported-through`, and the same Iceberg commit that adds the
rows moves that property forward. A crash between the two cannot happen, so a rerun neither skips nor repeats
a window. `export.py --window <unix second>` exports one window again and replaces its rows, for late data.

```mermaid
sequenceDiagram
    participant E as export.py
    participant V as VictoriaMetrics
    participant T as Iceberg table
    E->>T: read exported-through
    loop each window with end <= now - LAG_SECONDS
        E->>V: /api/v1/export start..end
        V-->>E: deduplicated raw samples
        E->>T: commit: append rows, exported-through = end
    end
```

Everything runs locally: VictoriaMetrics and vmagent are the official release binaries in `.bin/`,
[moto](https://github.com/getmoto/moto) plays S3 as a plain Python process, and
[pyiceberg](https://py.iceberg.apache.org/) writes the table with a SQLite catalog. No Docker, no AWS account.

## Requirements

- [uv](https://docs.astral.sh/uv/)
- macOS on Apple silicon, curl and shasum. `make install` downloads VictoriaMetrics v1.158.0
  (`victoria-metrics-darwin-arm64` and `vmutils-darwin-arm64`) from GitHub releases and checks them
  against the published checksums. For another platform, set `VM_PLATFORM` (for example `linux-amd64`).

## Running

```sh
make install     # .bin/victoria-metrics-prod, .bin/vmagent-prod, and the Python environment
make s3          # terminal 1: moto on localhost:5058
make vm          # terminal 2: VictoriaMetrics on localhost:8430, data in .vm-data/
make vmagent     # terminal 3: vmagent on localhost:8431, queue in .vmagent-data/
make init        # create the bucket, catalog.db and the table
make sensor      # terminal 4: sensor-1..3, one sample per second each
make export ARGS="--since $(($(date +%s) - 300))"   # first run; later runs need no arguments
make query       # rows per window and device, gaps in sequence numbers, duplicates
```

`make sensor ARGS="--devices late-1 --start <unix second> --count 30"` sends 30 samples per device with
timestamps from `--start` at once, instead of live. Samples are derived from device and timestamp, so the same
arguments send identical samples again. `WINDOW_SECONDS` (default 60) and `LAG_SECONDS` (default 30) set the
windows; ports are `VM_PORT`, `VMAGENT_PORT` and `MOTO_PORT`.

moto keeps everything in memory, so run `make init` after every `make s3`; it also deletes `catalog.db`,
which would point at files moto no longer has.

Each line `sensor,device=sensor-1 temperature=21.3,seq=42i <ns>` becomes two series,
`sensor_temperature{device="sensor-1"}` and `sensor_seq{device="sensor-1"}`. `seq` counts up from 0 in each
sensor run, so a missing number is a lost sample. `export.py` joins the two series back into one row per device
and timestamp.

## Flags, as printed by `-help` of v1.158.0

| Flag | Default | Here |
| --- | --- | --- |
| `-dedup.minScrapeInterval` | none (deduplication is off) | `1s`: "Leave only the last sample in every time series per each discrete interval" |
| `-search.latencyOffset` | `30s` | default. "The time when data points become visible in query results after the collection." It applies to queries such as `/api/v1/query_range`; `/api/v1/export` reads raw samples |
| `-search.cacheTimestampOffset` | `5m0s` | default. Responses for the last 5 minutes always come from raw data, not the response cache |
| `-inmemoryDataFlushInterval` | `5s` | default. How often in-memory data is saved so it survives a crash |
| vmagent `-remoteWrite.tmpDataPath` | `vmagent-remotewrite-data` | `.vmagent-data/` |
| vmagent `-remoteWrite.maxDiskUsagePerURL` | `0` (unlimited) | default. When set and full, the oldest buffered data is dropped |
| vmagent `-remoteWrite.flushInterval` | `1s` | default |
| vmagent `-remoteWrite.retryMaxInterval` | `1m0s` | default. Retries back off from 1 s up to this |

Measured here: a sample pushed to an existing series showed up in `/api/v1/export` 2.7 to 4.7 s later,
through vmagent or straight to VictoriaMetrics. The first sample of a new series took 7 to 10 s. The 30 s lag
covers that with room to spare.

Deduplication also applies to `/api/v1/export`. The same sample written twice to a second VictoriaMetrics
without the flag came back twice:

```
{"metric":{"__name__":"probe_c_v"},"values":[1,1],"timestamps":[1797240212000,1797240212000]}
```

and once with `-dedup.minScrapeInterval=1s`:

```
{"metric":{"__name__":"probe_c_v"},"values":[1],"timestamps":[1797240163000]}
```

## Experiments

One run, in order: the live sensors started at 09:25:54 UTC, VictoriaMetrics was down from 09:26:43 to
09:27:03, `resend-1` was sent twice, then everything was exported, then late data arrived.

### 1. VictoriaMetrics down for 20 s

The sensors kept pushing to vmagent, which logged

```
warn  VictoriaMetrics/app/vmagent/remotewrite/client.go:437  couldn't send a block with size 142 bytes to "1:secret-url": Post "http://localhost:8430/api/v1/write": dial tcp4 127.0.0.1:8430: connect: connection refused
```

and resent the blocks after the restart. The outage falls in the windows 09:26 and 09:27:

```
exporting 60s windows from 2026-12-14T09:24:00+00:00, closed before 2026-12-14T09:28:03+00:00
  window 2026-12-14T09:24:00+00:00: 120 samples from VictoriaMetrics -> 60 rows, devices ['resend-1']
  window 2026-12-14T09:25:00+00:00: 36 samples from VictoriaMetrics -> 18 rows, devices ['sensor-1', 'sensor-2', 'sensor-3']
  window 2026-12-14T09:26:00+00:00: 360 samples from VictoriaMetrics -> 180 rows, devices ['sensor-1', 'sensor-2', 'sensor-3']
  window 2026-12-14T09:27:00+00:00: 360 samples from VictoriaMetrics -> 180 rows, devices ['sensor-1', 'sensor-2', 'sensor-3']
```

```
sensors.readings: 438 rows, 4 snapshots, exported through 1797240480
rows per window and device:
  09:24:00 resend-1: 60
  09:25:00 sensor-1: 6
  09:25:00 sensor-2: 6
  09:25:00 sensor-3: 6
  09:26:00 sensor-1: 60
  09:26:00 sensor-2: 60
  09:26:00 sensor-3: 60
  09:27:00 sensor-1: 60
  09:27:00 sensor-2: 60
  09:27:00 sensor-3: 60
sequence numbers per device:
  resend-1: seq 0-59, 60 rows, no gaps
  sensor-1: seq 0-125, 126 rows, no gaps
  sensor-2: seq 0-125, 126 rows, no gaps
  sensor-3: seq 0-125, 126 rows, no gaps
duplicate (device, ts) rows: 0
```

Every second is there: 60 rows per device in both windows of the outage, and seq 0-125 without gaps.
The samples carry the sensor's timestamps, so arriving 20 s late puts them in the right window anyway.

### 2. The same samples sent twice

```
sent 60 samples for ['resend-1'] from 1797240240 to 1797240299
sent 60 samples for ['resend-1'] from 1797240240 to 1797240299
60 samples of sensor_seq for resend-1 in VictoriaMetrics
```

120 samples were written per series, VictoriaMetrics returned 60. The export line for 09:24 above reads
120 samples because each row is two series (`seq` and `temperature`). A sensor or vmagent that resends after
a lost answer therefore creates no duplicates, as long as it resends the same timestamps.

### 3. Late data for a window already exported

30 samples of `late-1`, timestamped 09:26:15 to 09:26:44, arrived after 09:26 was exported. A normal export
does not look back:

```
exporting 60s windows from 2026-12-14T09:28:00+00:00, closed before 2026-12-14T09:28:22+00:00
```

and the table had no `late-1`. Exporting the window again replaces its rows:

```
re-exporting window 2026-12-14T09:26:00+00:00
  window 2026-12-14T09:26:00+00:00: 420 samples from VictoriaMetrics -> 210 rows, devices ['late-1', 'sensor-1', 'sensor-2', 'sensor-3']
```

```
sensors.readings: 468 rows, 6 snapshots, exported through 1797240480
rows per window and device:
  09:24:00 resend-1: 60
  09:25:00 sensor-1: 6
  09:25:00 sensor-2: 6
  09:25:00 sensor-3: 6
  09:26:00 late-1: 30
  09:26:00 sensor-1: 60
  09:26:00 sensor-2: 60
  09:26:00 sensor-3: 60
  09:27:00 sensor-1: 60
  09:27:00 sensor-2: 60
  09:27:00 sensor-3: 60
sequence numbers per device:
  late-1: seq 0-29, 30 rows, no gaps
  resend-1: seq 0-59, 60 rows, no gaps
  sensor-1: seq 0-125, 126 rows, no gaps
  sensor-2: seq 0-125, 126 rows, no gaps
  sensor-3: seq 0-125, 126 rows, no gaps
duplicate (device, ts) rows: 0
```

`late-1` is in, and the sensors still have 60 rows each in 09:26. The overwrite is one commit with two
snapshots, a delete of the window's 180 rows and an append of 210:

```
APPEND  added-records 60   total-records 60
APPEND  added-records 18   total-records 78
APPEND  added-records 180  total-records 258
APPEND  added-records 180  total-records 438
DELETE  deleted-records 180  total-records 258
APPEND  added-records 210  total-records 468
```

## Things to notice

- **The lag only covers normal delays.** A window is exported once its end is 30 s old. Samples that arrive
  later, from vmagent after an outage longer than that, or from an edge that was offline, are in
  VictoriaMetrics but not in the table until the window is exported again. In experiment 1 the export ran
  after vmagent had caught up. A real exporter would wait while vmagent still has data queued
  (`vmagent_remotewrite_pending_data_bytes`, plus blocks still in retry), or re-export the last few windows on
  a schedule. Re-exporting is cheap and safe because it replaces the window.
- **vmagent kept the outage in memory, not on disk.** During the 20 s outage
  `vmagent_remotewrite_pending_data_bytes` stayed at 0: the blocks waited in memory, being retried. vmagent
  is expected to write to `.vmagent-data/` when the in-memory queue fills or on a clean shutdown (not tested
  here), so a SIGKILL of vmagent during an outage can lose what it holds. Sensors that keep their own buffer until VictoriaMetrics has the data
  close that gap; vmagent's answer only means vmagent has the samples.
- **Deduplication needs the sensor's timestamps.** Two copies collapse because they have the same series and
  the same timestamp to the second. If vmagent or VictoriaMetrics stamped the samples on arrival, a resend
  would be a second sample. With the 1 s interval, two different samples in the same second keep only one, so
  the interval must be shorter than the sampling interval.
- **The window is the unit, not the object.** The table knows how far it has been exported, Iceberg
  snapshots record every change, and readers see whole commits only. Nothing lists S3 or keeps a row per file.
- **Small files.** One commit per minute writes one small Parquet file and a few metadata files. The overwrite
  left the old file of 09:26 in S3 until snapshots are expired. A real table needs compaction and snapshot
  expiry, and probably a partition by day.
- **VictoriaMetrics is the system to keep running**, as the stream is in `log-first-nats`. vmagent buffers
  while it is down, but nothing else accepts data. Production runs replicated vminsert/vmstorage (the cluster
  version) or two single nodes with vmagent writing to both.
- **moto is a mock.** It mimics the S3 API, not its guarantees. pyiceberg's SQLite catalog stands in for a
  REST or Glue catalog.
