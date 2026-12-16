# ingest-write-path-comparison

A small experiment that compares ways to ingest sensor readings into an object store and a metadata table, and measures what each one does when the database stops or the gateway dies before it answers.

Everything runs locally with Docker Compose: MySQL 8.4, RustFS (an S3-compatible store) and one Go binary that acts as the gateway, the worker, the client and the report.

## The write paths

Each step changes one thing from the previous one.

| | Before the response | Key | Response needs the database | Worker |
|---|---|---|---|---|
| A | `INSERT 'init'` → PUT → `UPDATE 'ready'` | MySQL auto-increment ID | yes | finishes or deletes rows stuck in `init` |
| B | same as A; a resent reading finds its row again | client's (device, seq, time) | yes | same as A |
| C | PUT → `INSERT IGNORE ... 'ready'` | client's | yes | lists the bucket and adds missing rows |
| D | PUT | client's | no | lists the bucket and adds missing rows |
| E | PUT → PUT an empty marker `inbox/<key>` | client's | no | lists `inbox/`, adds the rows, deletes the markers |
| E_Batch | PUT → wait for the marker `inbox/<UUID>` that lists the keys of 100 ms | client's | no | lists `inbox/`, reads each marker, adds the rows, deletes the markers |
| F | PUT → PUT an empty marker `arrivals/<UUIDv7>/<key>` | client's | no | lists `arrivals/` after a saved position and moves the position |
| G | same as F; a marker that took 5 s or more makes the gateway insert the row itself | client's | only for late markers | same as F |

- A → B changes who makes the key.
- B → C changes the order of the writes.
- C → D takes the database out of the response.
- D → E lets the worker list only what is new, instead of the last two hours.
- E → E_Batch puts one marker per 100 ms of readings instead of one per reading.
- E → F keeps the markers and remembers how far the worker has read, instead of deleting.
- F → G closes F's gap for markers that arrive late.

In F the worker moves its position only up to markers older than 10 s (the allowed lateness), because a marker's UUID is made before its PUT finishes and a slow PUT can land behind the position. A marker that lands more than 10 s late is never read. G makes the gateway insert the row itself when its marker took 5 s or more, and answer 503 if that fails, so the client resends.

The client resends a reading until it gets a 2xx, as an edge computer that buffers would. The worker runs every 2 seconds. In C and D it lists only the current and the previous hour's prefix (`yyyy/mm/dd/hh/`); a reading that arrives later than that would need a full listing, which this sample leaves out.

## Run

```sh
make run    PATTERN=A                              # A to G, or E_Batch
make outage PATTERN=...                            # stop MySQL for 10 s while sending
make run    PATTERN=...  CRASH_AFTER_PUT_RATE=0.2  # drop 20% of responses right after the PUT
make run    PATTERN=F    SLOW_MARKER_RATE=0.05 CLIENT_TIMEOUT=30  # delay 5% of markers by 12 s
make clean
```

Each target starts from an empty table and bucket. The client sends 3 devices × 200 readings, one every 100 ms per device. `report` waits 15 s for the worker and then prints:

- `objects`: objects in the bucket, and the difference from the readings sent
- `rows`: rows in `ready` and `init`
- `received -> ready`: how long a reading took to get a `ready` row (p50, p99). In A and B this starts at the `INSERT`, in C at the request, in D at the object's `LastModified`, in E, F and G at the marker's `LastModified` (or, for G's late markers, when the UUID was made).

## Results

600 readings per run, one run per cell, on one laptop. "Rejected" counts 5xx responses and "no response" counts dropped connections; the client resent the reading after each.

| | Condition | Rejected / no response | Time to send all | Objects | `ready` rows | `received -> ready` p50 / p99 |
|---|---|---|---|---|---|---|
| A | normal | 0 / 0 | 23 s | 600 | 600 | 11 ms / 22 ms |
| A | MySQL stopped 10 s | 45 / 0 | 39 s | 600 | 600 | 12 ms / 51 ms |
| A | 20% crash after PUT | 0 / 164 | 87 s | 764 (+164) | 764 (+164) | 11 ms / 12.0 s |
| B | normal | 0 / 0 | 24 s | 600 | 600 | 12 ms / 59 ms |
| B | MySQL stopped 10 s | 45 / 0 | 39 s | 600 | 600 | 12 ms / 19 ms |
| B | 20% crash after PUT | 0 / 183 | 92 s | 600 | 600 | 13 ms / 2.1 s |
| C | normal | 0 / 0 | 25 s | 600 | 600 | 10 ms / 83 ms |
| C | MySQL stopped 10 s | 45 / 0 | 38 s | 600 | 600 | 8 ms / 25 ms |
| C | 20% crash after PUT | 0 / 140 | 73 s | 600 | 600 | 7 ms / 892 ms |
| D | normal | 0 / 0 | 22 s | 600 | 600 | 1.1 s / 2.0 s |
| D | MySQL stopped 10 s | 0 / 0 | 25 s | 600 | 600 | 9.7 s / 20.5 s |
| D | 20% crash after PUT | 0 / 167 | 85 s | 600 | 600 | 949 ms / 2.1 s |
| E | normal | 0 / 0 | 24 s | 600 | 600 | 965 ms / 2.0 s |
| E | MySQL stopped 10 s | 0 / 0 | 23 s | 600 | 600 | 4.4 s / 15.8 s |
| E | 20% crash after PUT | 0 / 131 | 68 s | 600 | 600 | 970 ms / 2.0 s |
| E_Batch | normal | 0 / 0 | 44 s | 600 | 600 | 1.0 s / 2.0 s |
| E_Batch | MySQL stopped 10 s | 0 / 0 | 44 s | 600 | 600 | 1.4 s / 15.4 s |
| E_Batch | 20% crash after PUT | 0 / 153 | 97 s | 600 | 600 | 1.0 s / 2.0 s |
| F | normal | 0 / 0 | 23 s | 600 | 600 | 1.2 s / 2.3 s |
| F | MySQL stopped 10 s | 0 / 0 | 23 s | 600 | 600 | 4.8 s / 16.2 s |
| F | 20% crash after PUT | 0 / 150 | 78 s | 600 | 600 | 1.1 s / 2.1 s |
| F | 5% of markers 12 s late | 0 / 0 | 179 s | 600 | **587 (−13)** | 1.0 s / 2.1 s |
| G | normal | 0 / 0 | 23 s | 600 | 600 | 1.2 s / 2.3 s |
| G | MySQL stopped 10 s | 0 / 0 | 23 s | 600 | 600 | 4.6 s / 16.1 s |
| G | 20% crash after PUT | 0 / 157 | 81 s | 600 | 600 | 1.1 s / 2.1 s |
| G | 5% of markers 12 s late | 0 / 0 | 119 s | 600 | 600 | 1.1 s / 12.0 s |

What the runs show:

- No reading was lost and no row was left in `init` in any run. Every object was stored; only F with late markers left objects without rows.
- A, B and C rejected writes while MySQL was down, and the devices needed about 15 s longer to send everything. D to G accepted every write and took as long as in normal operation.
- After a dropped response, A kept one extra object and row per resend (+164 for 164 dropped responses). B to G, which use the client's key, kept none.
- In A, B and C a reading has its `ready` row when the response arrives. In D it gets one on the worker's next pass, about 1 s later in normal operation and up to about 20 s later after the database comes back.
- E_Batch waits up to 100 ms for its marker before it answers, and the client sends the next reading only after the answer, so sending took about twice as long as in E. With 30 devices (6,000 readings, `DEVICES=30`, worker stopped while sending), E put 6,000 markers and E_Batch 200, 30 keys each.
- E, F and G give the same picture as D, with a worker that reads only new markers. After an outage they caught up faster than D (p99 about 16 s against 20 s).
- With markers 12 s late, F missed 13 readings: their objects are stored, but no row will ever be made for them. G made those rows from the gateway; they are its p99 of 12 s.
- The p99 of 12 s in A's crash run is the worker finishing rows that waited 10 s in `init`. In B the resent reading finishes its own row, so the p99 is about the client's 1 s retry delay.
- The time-to-send and the crash counts move between runs with the random draws; repeated runs during development gave the same picture.

## Notes

- The object store's events are not used, because the store this was written for, an S3-compatible service, sends none.
- Each pass of the C and D worker reads every key of the last two hours from both the table and the bucket, so its cost grows with the hourly volume. At production volume it would need finer prefixes or a check of each device's sequence gaps, plus a periodic full reconciliation.
- `CRASH_AFTER_PUT_RATE` aborts the HTTP handler after the PUT, so the client gets no response and nothing after the PUT runs.
- `SLOW_MARKER_RATE` sleeps 12 s (the allowed lateness plus 2 s) before a marker's PUT. A client that gives up first resends, and the resend's marker is usually on time, so the late-marker runs use `CLIENT_TIMEOUT=30` (seconds, default 5).
- E_Batch starts its 100 ms window at the first key, so at low traffic every reading waits the full window for a marker of few keys. It pays off only when one gateway receives many readings per window; a size limit that closes the batch early would cut the wait at high traffic.
- F and G depend on the gateways' clocks. This setup has one gateway, so it cannot show clock skew between gateways; skew larger than the allowed lateness would act like a late marker.
- Endpoints and credentials are hard-coded for the local setup.
