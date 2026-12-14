# data-pipeline-examples

Small examples for trying data pipeline building blocks locally. Each directory is
independent: run `make` inside it. Each README lists what it needs.

| Directory | What it shows |
| --- | --- |
| [s3-sqs-moto](s3-sqs-moto) | A PUT to S3 makes S3 itself send an event to SQS; a consumer reads the event and prints the object. Failed messages are redelivered and move to a DLQ after 3 tries. Runs on moto. |
| [object-ingest-patterns](object-ingest-patterns) | Five ways to make sure every object written to storage gets processed: S3 notifications, request IDs from a gateway, listing prefixes, PUT-then-register and PUT-then-enqueue with reconcilers. Experiments take the database or the queue down to show which ones keep accepting data. Runs on moto and SQLite. |
| [mqtt-ingest](mqtt-ingest) | MQTT as the front door: sensors publish to Mosquitto, a single sink writes batches to S3 and registers them. Shows what a QoS 1 PUBACK means, how the broker buffers while the sink is down, and that QoS 0 is lost. |
| [log-first-nats](log-first-nats) | Log first, the way Kafka is used: sensors write to a NATS JetStream stream, processing reads the stream directly, and an archiver writes batches to S3. Durable consumers resume where they stopped, and the stream can be replayed. |
