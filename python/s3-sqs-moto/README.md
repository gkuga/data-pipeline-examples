# s3-sqs-moto

When a PUT to S3 succeeds, **S3 itself** sends an event to SQS. A consumer reads the
queue, fetches the object from S3 and prints it. This is the skeleton of AWS's
S3 → SQS → (Lambda), running locally on [moto](https://github.com/getmoto/moto), a mock of the AWS APIs.
moto runs as a plain Python process, so Docker is not needed.

```mermaid
flowchart LR
    client["aws s3 cp"] -- PUT --> s3[(S3 raw)]
    s3 -- "ObjectCreated:Put" --> q[[SQS events]]
    q --> consumer[consumer.py]
    consumer -- GET --> s3
    q -. "after 3 receives" .-> dlq[[SQS events-dlq]]
```

The client only does a PUT and never touches the queue. Sending the notification is the storage's job.

## Requirements

- [uv](https://docs.astral.sh/uv/) (installs moto and boto3)
- AWS CLI v2

No AWS account is needed.

## Running

```sh
make install
make server            # terminal 1: moto (S3 and SQS) on localhost:5055
make init              # terminal 2: create the bucket, the queues and the notification
make consume           # terminal 2: keep reading the queue (Ctrl-C to stop)
make put               # terminal 3: PUT sample/hello.txt
make put FILE=sample/poison.txt   # a file the consumer fails on
make dlq               # show the messages that moved to the DLQ
```

moto keeps everything in memory, so run `make init` after every `make server`.

To use another port, pass it to every target: `make server PORT=5060`, `make init PORT=5060`, and so on.

## Sample output

```
received cc4a3e47 (receive count 1)
  s3:TestEvent (sent when the notification was configured)
  deleted
received 4f9681cc (receive count 1)
  ObjectCreated:Put raw/input/hello.txt
  s3://raw/input/hello.txt:
    | Hello from S3!
    | This file was PUT, and S3 told SQS about it.
  deleted
received df5d2e20 (receive count 1)
  ObjectCreated:Put raw/input/poison.txt
  failed: content contains FAIL; leaving it on the queue
received df5d2e20 (receive count 2)
  ...
received df5d2e20 (receive count 3)
  ...
```

After three receives, the poison.txt message shows up in the DLQ (`make dlq`).

## What to look at

- **S3 sends the notification.** [notification.json](notification.json) says "send `ObjectCreated:*` on `raw`
  to `events`", and that is all. The writer does not know about the queue. Saving the configuration
  sends one `s3:TestEvent`, as on AWS.
- **The consumer receives, processes, then deletes.** A message that is not deleted comes back after
  the visibility timeout (5 seconds here). That is why `receive count` goes up.
- **Messages that keep failing go to the DLQ.** With `maxReceiveCount: 3` in the `RedrivePolicy`, a
  message received three times without being deleted moves to `events-dlq`, so it cannot clog the main queue.
- **Lambda does the same thing.** For a Lambda function triggered by SQS, AWS runs this loop for you
  (receive, delete on success, leave on failure). Here it is a plain loop, so you can watch it.

## moto vs AWS

- moto mimics the shape and behaviour of the APIs. It does not reproduce delivery guarantees such as
  persisting and retrying notifications.
- Keys in events are encoded differently. moto sends `input/hello.txt` as `input%2Fhello.txt`; AWS does
  not encode `/`. `unquote_plus` decodes both.
