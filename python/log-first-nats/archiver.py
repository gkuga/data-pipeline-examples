import asyncio
import json
import os
import time

import nats.errors

from common import ARCHIVE_BUCKET, STREAM, connect, s3

BATCH_SIZE = int(os.environ.get("BATCH_SIZE", "10"))
BATCH_SECONDS = float(os.environ.get("BATCH_SECONDS", "5"))


async def collect(sub):
    batch = []
    while not batch:
        try:
            batch = await sub.fetch(BATCH_SIZE, timeout=30)
        except nats.errors.TimeoutError:
            pass
    deadline = time.monotonic() + BATCH_SECONDS
    while len(batch) < BATCH_SIZE and (left := deadline - time.monotonic()) > 0:
        try:
            batch += await sub.fetch(BATCH_SIZE - len(batch), timeout=left)
        except nats.errors.TimeoutError:
            break
    return batch


async def main():
    nc, js = await connect()
    sub = await js.pull_subscribe("sensors.>", durable="archiver", stream=STREAM)
    print(f"archiver: batches of {BATCH_SIZE} messages or {BATCH_SECONDS:g}s")
    while True:
        batch = await collect(sub)
        seqs = [m.metadata.sequence.stream for m in batch]
        key = f"readings/{seqs[0]:012d}-{seqs[-1]:012d}.jsonl"
        lines = [json.dumps({"stream_seq": s, **json.loads(m.data)}) for s, m in zip(seqs, batch)]
        s3.put_object(Bucket=ARCHIVE_BUCKET, Key=key, Body="\n".join(lines) + "\n")
        # Acking only after the PUT means a crash in between redelivers the batch.
        for m in batch:
            await m.ack_sync()
        print(f"  wrote s3://{ARCHIVE_BUCKET}/{key} ({len(batch)} messages)")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
