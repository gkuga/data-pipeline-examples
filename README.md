# data-pipeline-examples

Small examples for trying data pipeline building blocks locally, grouped by language under
`python/` and `go/`. Each example is independent: run `make` inside it. Each README lists what it needs.

[summary.md](summary.md) puts the findings together: where the first durable copy is, the constraints
(volume, real time, money, operations and more), and the ways to know how far processing has got.

| Directory | Language | What it shows |
| --- | --- | --- |
| [s3-sqs-moto](python/s3-sqs-moto) | Python | A PUT to S3 makes S3 itself send an event to SQS; a consumer reads the event and prints the object. Failed messages are redelivered and move to a DLQ after 3 tries. Runs on moto. |
| [object-ingest-patterns](python/object-ingest-patterns) | Python | Fifteen ways to make sure every reading sent to object storage gets processed: S3 notifications, request IDs, listing, register or enqueue after the PUT, edge-made IDs, a local spool, batches with manifests, presigned uploads, an outbox, a split between a hot path for beacons and a batched archive, batches buffered on the edge (with the gateway registering them, or with workers that pull), and the request-ID design with a queue and a status ledger, with the ID from the database or from the edge. Experiments take the database or the queue down and drop responses, to show which ones keep accepting data and which ones duplicate it. Runs on moto and SQLite. |
| [mqtt-ingest](python/mqtt-ingest) | Python | MQTT as the front door: sensors publish to Mosquitto, a single sink writes batches to S3 and registers them. Shows what a QoS 1 PUBACK means, how the broker buffers while the sink is down, and that QoS 0 is lost. |
| [log-first-nats](python/log-first-nats) | Python | Log first, the way Kafka is used: sensors write to a NATS JetStream stream, processing reads the stream directly, and an archiver writes batches to S3. Durable consumers resume where they stopped, and the stream can be replayed. |
| [tsdb-iceberg](python/tsdb-iceberg) | Python | A time series database as the ingest store: sensors push to vmagent and VictoriaMetrics, and an exporter writes each closed time window to an Iceberg table on S3, moving a watermark in the same commit. Shows vmagent riding out a VictoriaMetrics outage, deduplication of resent samples, and re-exporting a window for late data. Runs on moto. |
| [ingest-write-path-comparison](go/ingest-write-path-comparison) | Go | Eight write paths for readings that go to object storage and a metadata table, from a database row made before the PUT to an object store with no database in the response, where the worker reads empty marker objects after a saved position. Experiments stop the database, drop responses and delay markers, to show which paths keep accepting data, which duplicate it and which miss it. Runs on MySQL and RustFS. |
