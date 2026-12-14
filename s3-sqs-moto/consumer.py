import json
import os
from urllib.parse import unquote_plus

import boto3

ENDPOINT = os.environ.get("AWS_ENDPOINT_URL", "http://localhost:5055")
QUEUE_NAME = os.environ.get("QUEUE_NAME", "events")

s3 = boto3.client("s3", endpoint_url=ENDPOINT)
sqs = boto3.client("sqs", endpoint_url=ENDPOINT)
queue_url = sqs.get_queue_url(QueueName=QUEUE_NAME)["QueueUrl"]


def process(bucket, key):
    body = s3.get_object(Bucket=bucket, Key=key)["Body"].read().decode("utf-8")
    if "FAIL" in body:
        raise RuntimeError("content contains FAIL")
    print(f"  s3://{bucket}/{key}:")
    for line in body.splitlines():
        print(f"    | {line}")


def handle(message):
    body = json.loads(message["Body"])
    if body.get("Event") == "s3:TestEvent":
        print("  s3:TestEvent (sent when the notification was configured)")
        return
    for record in body["Records"]:
        bucket = record["s3"]["bucket"]["name"]
        # Keys in S3 events are URL-encoded ("a b.csv" arrives as "a+b.csv").
        key = unquote_plus(record["s3"]["object"]["key"])
        print(f"  {record['eventName']} {bucket}/{key}")
        process(bucket, key)


def main():
    print(f"polling {queue_url}")
    while True:
        resp = sqs.receive_message(
            QueueUrl=queue_url,
            MaxNumberOfMessages=10,
            WaitTimeSeconds=10,
            MessageSystemAttributeNames=["ApproximateReceiveCount"],
        )
        for message in resp.get("Messages", []):
            count = message["Attributes"]["ApproximateReceiveCount"]
            print(f"received {message['MessageId'][:8]} (receive count {count})")
            try:
                handle(message)
            except Exception as e:
                # Left undeleted, it is redelivered after the visibility timeout.
                print(f"  failed: {e}; leaving it on the queue")
                continue
            sqs.delete_message(QueueUrl=queue_url, ReceiptHandle=message["ReceiptHandle"])
            print("  deleted")


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
