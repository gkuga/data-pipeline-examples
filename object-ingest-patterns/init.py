import json
import os

from common import (BATCH_BUCKET, DB_PATH, DLQ_NAME, ENQUEUE_BUCKET, ENQUEUE_QUEUE_NAME,
                    GATEWAY_BUCKET, IDEMPOTENT_BUCKET, LIST_BUCKET, NOTIFY_BUCKET, OUTBOX_BUCKET,
                    OUTBOX_QUEUE_NAME, PRESIGN_BUCKET, QUEUE_NAME, REGISTER_BUCKET, SCHEMA,
                    SPLIT_BUCKET, SPOOL_BUCKET, HOT_QUEUE_NAME, EDGE_BATCH_BUCKET, LEDGER_BUCKET, LEDGER_QUEUE_NAME,
                    EDGE_LEDGER_BUCKET, EDGE_LEDGER_QUEUE_NAME, EDGE_PULL_BUCKET, connect, s3,
                    sqs)

BUCKETS = (NOTIFY_BUCKET, GATEWAY_BUCKET, LIST_BUCKET, REGISTER_BUCKET, ENQUEUE_BUCKET,
           IDEMPOTENT_BUCKET, SPOOL_BUCKET, BATCH_BUCKET, PRESIGN_BUCKET, OUTBOX_BUCKET, SPLIT_BUCKET,
           EDGE_BATCH_BUCKET, LEDGER_BUCKET, EDGE_LEDGER_BUCKET, EDGE_PULL_BUCKET)


def queue_arn(url):
    attrs = sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["QueueArn"])
    return attrs["Attributes"]["QueueArn"]


def create_queue(name):
    return sqs.create_queue(QueueName=name, Attributes={"VisibilityTimeout": "5"})["QueueUrl"]


def create_enqueue_queue():
    return create_queue(ENQUEUE_QUEUE_NAME)


def main():
    for bucket in BUCKETS:
        s3.create_bucket(Bucket=bucket)

    dlq_url = sqs.create_queue(QueueName=DLQ_NAME)["QueueUrl"]
    redrive = {"deadLetterTargetArn": queue_arn(dlq_url), "maxReceiveCount": "5"}
    queue_url = sqs.create_queue(
        QueueName=QUEUE_NAME,
        Attributes={"VisibilityTimeout": "5", "RedrivePolicy": json.dumps(redrive)},
    )["QueueUrl"]
    s3.put_bucket_notification_configuration(
        Bucket=NOTIFY_BUCKET,
        NotificationConfiguration={
            "QueueConfigurations": [
                {"QueueArn": queue_arn(queue_url), "Events": ["s3:ObjectCreated:*"]}
            ]
        },
    )

    create_enqueue_queue()
    sqs.create_queue(QueueName=OUTBOX_QUEUE_NAME, Attributes={"VisibilityTimeout": "5"})
    sqs.create_queue(QueueName=HOT_QUEUE_NAME, Attributes={"VisibilityTimeout": "5"})
    create_queue(LEDGER_QUEUE_NAME)
    create_queue(EDGE_LEDGER_QUEUE_NAME)

    if os.path.exists(DB_PATH):
        os.remove(DB_PATH)
    connect().executescript(SCHEMA)

    print(f"buckets: {', '.join(BUCKETS)} ({NOTIFY_BUCKET} -> queue {QUEUE_NAME})")
    print(f"queues: {QUEUE_NAME}, {ENQUEUE_QUEUE_NAME}, {OUTBOX_QUEUE_NAME}, {HOT_QUEUE_NAME}, "
          f"{LEDGER_QUEUE_NAME}, {EDGE_LEDGER_QUEUE_NAME}")
    print(f"database: {DB_PATH}")


if __name__ == "__main__":
    main()
