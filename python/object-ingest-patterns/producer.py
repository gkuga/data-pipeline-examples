import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import random
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone

from common import (BATCH_GATEWAY_URL, ENQUEUE_GATEWAY_URL, GATEWAY_URL, IDEMPOTENT_GATEWAY_URL,
                    LIST_BUCKET, NOTIFY_BUCKET, OUTBOX_GATEWAY_URL, PRESIGN_GATEWAY_URL,
                    REGISTER_GATEWAY_URL, SPLIT_GATEWAY_URL, SPOOL_GATEWAY_URL, LEDGER_GATEWAY_URL,
                    EDGE_LEDGER_GATEWAY_URL, s3)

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


def post_reading(url, body, path="/readings"):
    req = urllib.request.Request(f"{url}{path}", data=body, method="POST")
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


def post_idempotent(device, seq, body):
    reply = post_reading(IDEMPOTENT_GATEWAY_URL, body)
    return f"s3://idempotent-raw/{reply['key']} registered={reply['registered']}"


def post_spool(device, seq, body):
    return f"spool_id {post_reading(SPOOL_GATEWAY_URL, body)['spool_id']}"


def post_batch(device, seq, body):
    return f"window {post_reading(BATCH_GATEWAY_URL, body)['window']}"


def upload_presigned(device, seq, body):
    issued = post_reading(PRESIGN_GATEWAY_URL, b"", "/uploads")
    # urllib defaults to a form content type, which the server would parse away.
    put = urllib.request.Request(
        issued["url"], data=body, method="PUT", headers={"Content-Type": "application/json"}
    )
    urllib.request.urlopen(put).close()
    if SKIP_COMPLETE:
        return f"uploaded {issued['key']} (complete skipped)"
    done = json.dumps({"key": issued["key"]}).encode()
    reply = post_reading(PRESIGN_GATEWAY_URL, done, "/uploads/complete")
    return f"uploaded {issued['key']} registered={reply['registered']}"


def post_outbox(device, seq, body):
    return f"request_id {post_reading(OUTBOX_GATEWAY_URL, body)['request_id']}"


def post_split(device, seq, body):
    reply = post_reading(SPLIT_GATEWAY_URL, body)
    return f"hot={reply['hot']} archived in window {reply['window']}"


def post_ledger(device, seq, body):
    reply = post_reading(LEDGER_GATEWAY_URL, body)
    return f"request_id {reply['request_id']} queued={reply['queued']}"


def post_edge_ledger(device, seq, body):
    reply = post_reading(EDGE_LEDGER_GATEWAY_URL, body)
    return f"{reply['request_id']} recorded={reply['recorded']} queued={reply['queued']}"


SENDERS = {
    "notify": put_notify,
    "gateway": post_gateway,
    "list": put_list,
    "register": post_register,
    "enqueue": post_enqueue,
    "idempotent": post_idempotent,
    "spool": post_spool,
    "batch": post_batch,
    "presign": upload_presigned,
    "outbox": post_outbox,
    "split": post_split,
    "ledger": post_ledger,
    "edge-ledger": post_edge_ledger,
}
SKIP_COMPLETE = False


def say(line):
    # One write per line keeps concurrent senders from interleaving.
    sys.stdout.write(line + "\n")


def main():
    parser = argparse.ArgumentParser(description="Send fake sensor readings.")
    parser.add_argument("pattern", choices=SENDERS)
    parser.add_argument("--devices", type=int, default=2)
    parser.add_argument("--count", type=int, default=3, help="readings per device")
    parser.add_argument("--interval", type=float, default=1.0, help="seconds between rounds")
    parser.add_argument("--retries", type=int, default=0, help="resends after an error, like an edge would")
    parser.add_argument("--skip-complete", action="store_true", help="presign: never call /complete")
    args = parser.parse_args()
    global SKIP_COMPLETE
    SKIP_COMPLETE = args.skip_complete

    send = SENDERS[args.pattern]

    def send_with_retries(device, seq):
        reading = {
            "device": device,
            "run": RUN_ID,
            "seq": seq,
            "temperature": round(random.uniform(18, 26), 1),
            "measured_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        }
        for attempt in range(args.retries + 1):
            try:
                where = send(device, seq, json.dumps(reading).encode())
                say(f"sent {device} #{seq} -> {where}")
                return
            except Exception as e:
                retry = "; resending" if attempt < args.retries else ""
                say(f"FAILED {device} #{seq}: {e}{retry}")

    # Each device is its own edge, so a round is sent concurrently.
    with ThreadPoolExecutor(max_workers=args.devices) as pool:
        for seq in range(args.count):
            devices = [f"sensor-{d + 1}" for d in range(args.devices)]
            list(pool.map(send_with_retries, devices, [seq] * args.devices))
            time.sleep(args.interval)

if __name__ == "__main__":
    main()
