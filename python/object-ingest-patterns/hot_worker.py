import json
import time

from botocore.exceptions import ClientError

from common import HOT_QUEUE_NAME, sqs


def main():
    seen = set()
    print(f"hot worker: polling {HOT_QUEUE_NAME}")
    while True:
        try:
            queue_url = sqs.get_queue_url(QueueName=HOT_QUEUE_NAME)["QueueUrl"]
            resp = sqs.receive_message(QueueUrl=queue_url, MaxNumberOfMessages=10, WaitTimeSeconds=5)
        except ClientError as e:
            print(f"  queue error: {e}; retrying")
            time.sleep(2)
            continue
        for message in resp.get("Messages", []):
            r = json.loads(message["Body"])
            reading_id = (r["device"], r["run"], r["seq"])
            # In memory on purpose: a beacon that is late is stale anyway, so
            # repeats only need catching for as long as they can arrive.
            if reading_id not in seen:
                seen.add(reading_id)
                latency_ms = (time.time() - r["received_at"]) * 1000
                print(f"  beacon {r['device']} #{r['seq']}: {r['temperature']} "
                      f"(handled {latency_ms:.0f} ms after the gateway got it)")
            sqs.delete_message(QueueUrl=queue_url, ReceiptHandle=message["ReceiptHandle"])


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
