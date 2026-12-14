import argparse
import json
import random
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone

from common import (ENQUEUE_GATEWAY_URL, GATEWAY_URL, LIST_BUCKET, NOTIFY_BUCKET,
                    REGISTER_GATEWAY_URL, s3)

# Workers skip keys they have processed, so a rerun must not reuse keys.
RUN_ID = f"{datetime.now(timezone.utc):%H%M%S}"


def put_notify(device, seq, body):
    key = f"{device}/{RUN_ID}-{seq:04d}.json"
    s3.put_object(Bucket=NOTIFY_BUCKET, Key=key, Body=body)
    return f"s3://{NOTIFY_BUCKET}/{key}"


def put_list(device, seq, body):
    # The minute prefix is what the list worker scans.
    key = f"{datetime.now(timezone.utc):%Y/%m/%d/%H%M}/{device}-{RUN_ID}-{seq:04d}.json"
    s3.put_object(Bucket=LIST_BUCKET, Key=key, Body=body)
    return f"s3://{LIST_BUCKET}/{key}"


def post_reading(url, body):
    req = urllib.request.Request(f"{url}/readings", data=body, method="POST")
    try:
        with urllib.request.urlopen(req) as resp:
            return json.load(resp)
    except urllib.error.HTTPError as e:
        raise RuntimeError(f"{e.code} {e.read().decode().strip()}")


def post_gateway(device, seq, body):
    return f"request_id {post_reading(GATEWAY_URL, body)['request_id']}"


def post_register(device, seq, body):
    reply = post_reading(REGISTER_GATEWAY_URL, body)
    return f"request_id {reply['request_id']} registered={reply['registered']}"


def post_enqueue(device, seq, body):
    reply = post_reading(ENQUEUE_GATEWAY_URL, body)
    return f"s3://{reply['bucket']}/{reply['key']} enqueued={reply['enqueued']}"


SENDERS = {
    "notify": put_notify,
    "gateway": post_gateway,
    "list": put_list,
    "register": post_register,
    "enqueue": post_enqueue,
}


def main():
    parser = argparse.ArgumentParser(description="Send fake sensor readings.")
    parser.add_argument("pattern", choices=SENDERS)
    parser.add_argument("--devices", type=int, default=2)
    parser.add_argument("--count", type=int, default=3, help="readings per device")
    parser.add_argument("--interval", type=float, default=1.0, help="seconds between rounds")
    args = parser.parse_args()

    send = SENDERS[args.pattern]
    for seq in range(args.count):
        for d in range(args.devices):
            device = f"sensor-{d + 1}"
            reading = {
                "device": device,
                "seq": seq,
                "temperature": round(random.uniform(18, 26), 1),
                "measured_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            }
            try:
                where = send(device, seq, json.dumps(reading).encode())
                print(f"sent {device} #{seq} -> {where}")
            except Exception as e:
                print(f"FAILED {device} #{seq}: {e}")
        time.sleep(args.interval)


if __name__ == "__main__":
    main()
