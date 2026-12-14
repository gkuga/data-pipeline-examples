import json
import os

from common import (DB_PATH, DLQ_NAME, ENQUEUE_BUCKET, ENQUEUE_QUEUE_NAME, GATEWAY_BUCKET,
                    LIST_BUCKET, NOTIFY_BUCKET, QUEUE_NAME, REGISTER_BUCKET, SCHEMA, connect,
                    s3, sqs)


def queue_arn(url):
    attrs = sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["QueueArn"])
    return attrs["Attributes"]["QueueArn"]


def create_enqueue_queue():
    return sqs.create_queue(QueueName=ENQUEUE_QUEUE_NAME, Attributes={"VisibilityTimeout": "5"})[
        "QueueUrl"
    ]


def main():
    for bucket in (NOTIFY_BUCKET, GATEWAY_BUCKET, LIST_BUCKET, REGISTER_BUCKET, ENQUEUE_BUCKET):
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

    if os.path.exists(DB_PATH):
        os.remove(DB_PATH)
    connect().executescript(SCHEMA)

    print(f"buckets: {NOTIFY_BUCKET} (-> queue {QUEUE_NAME}), {GATEWAY_BUCKET}, {LIST_BUCKET}, "
          f"{REGISTER_BUCKET}, {ENQUEUE_BUCKET}; queue {ENQUEUE_QUEUE_NAME}")
    print(f"database: {DB_PATH}")


if __name__ == "__main__":
    main()
