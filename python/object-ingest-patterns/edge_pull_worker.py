import argparse
import json
import sqlite3
import time
import zlib

from common import EDGE_PULL_BUCKET, connect, s3
from list_worker import LOOKBACK_MINUTES, recent_prefixes


def device_of(key):
    return key.split("/")[-2]


def batch_id_of(key):
    return key.rsplit("/", 1)[1].removesuffix(".jsonl")


def assigned(device, workers, index):
    return zlib.crc32(device.encode()) % workers == index


def pending_keys(db, workers, index):
    paginator = s3.get_paginator("list_objects_v2")
    keys = []
    for prefix in recent_prefixes():
        for page in paginator.paginate(Bucket=EDGE_PULL_BUCKET, Prefix=prefix):
            for obj in page.get("Contents", []):
                key = obj["Key"]
                if not assigned(device_of(key), workers, index):
                    continue
                row = db.execute("SELECT 1 FROM processed_batches WHERE batch_id = ?", (batch_id_of(key),))
                if row.fetchone() is None:
                    keys.append(key)
    # Oldest batch of each device first, so progress can move forward in order.
    return sorted(set(keys), key=lambda k: (device_of(k), batch_id_of(k)))


def advance_progress(db, device):
    row = db.execute("SELECT processed_through FROM device_progress WHERE device = ?", (device,)).fetchone()
    through = row[0] if row else -1
    while True:
        nxt = db.execute(
            "SELECT last_seq FROM processed_batches WHERE device = ? AND first_seq = ?", (device, through + 1)
        ).fetchone()
        if nxt is None:
            break
        through = nxt[0]
    db.execute(
        "INSERT INTO device_progress (device, processed_through) VALUES (?, ?)"
        " ON CONFLICT (device) DO UPDATE SET processed_through = excluded.processed_through",
        (device, through),
    )
    return through


def handle(db, key):
    lines = s3.get_object(Bucket=EDGE_PULL_BUCKET, Key=key)["Body"].read().decode().strip().splitlines()
    seqs = [json.loads(line)["seq"] for line in lines]
    device, batch_id = device_of(key), batch_id_of(key)
    print(f"  processed {batch_id}: {len(seqs)} readings, seq {seqs[0]}-{seqs[-1]}")
    db.execute("BEGIN")
    db.execute(
        "INSERT INTO processed_batches (batch_id, device, key, first_seq, last_seq) VALUES (?, ?, ?, ?, ?)",
        (batch_id, device, key, seqs[0], seqs[-1]),
    )
    through = advance_progress(db, device)
    db.execute("COMMIT")
    if through < seqs[0] - 1:
        print(f"  {device}: progress held at seq {through}; seq {through + 1}-{seqs[0] - 1} missing so far")


def main():
    parser = argparse.ArgumentParser(description="Lists new edge batches and processes the ones assigned to it.")
    parser.add_argument("--workers", type=int, default=1, help="how many workers share the devices")
    parser.add_argument("--index", type=int, default=0, help="this worker's share, 0 to workers-1")
    parser.add_argument("--max-batches", type=int, default=10, help="batches to process per scan")
    args = parser.parse_args()
    db = connect()
    print(f"edge pull worker {args.index}/{args.workers}: scanning the last {LOOKBACK_MINUTES} minutes,"
          f" up to {args.max_batches} batches a scan")
    while True:
        try:
            for key in pending_keys(db, args.workers, args.index)[: args.max_batches]:
                handle(db, key)
        except sqlite3.OperationalError as e:
            if db.in_transaction:
                db.execute("ROLLBACK")
            print(f"  database error: {e}; retrying")
        time.sleep(2)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
