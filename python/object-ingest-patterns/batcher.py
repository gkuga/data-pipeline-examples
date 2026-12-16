import json
import os
import threading
import time
from datetime import datetime, timezone

from common import s3
from register_gateway import new_request_id

WINDOW_SECONDS = int(os.environ.get("WINDOW_SECONDS", "10"))
FLUSH_SECONDS = float(os.environ.get("FLUSH_SECONDS", "2"))


def window_of(t):
    start = int(t) - int(t) % WINDOW_SECONDS
    return datetime.fromtimestamp(start, timezone.utc).strftime("%Y/%m/%d/%H%M%S")


class Pending:
    def __init__(self, body):
        self.body = body
        self.window = window_of(time.time())
        self.done = threading.Event()
        self.error = None


class Batcher:
    def __init__(self, bucket):
        self.bucket = bucket
        self.lock = threading.Lock()
        self.pending = []
        self.batches_by_window = {}
        threading.Thread(target=self.flush_forever, daemon=True).start()

    def add(self, body):
        """Blocks until the batch holding this reading is stored."""
        item = Pending(body)
        with self.lock:
            self.pending.append(item)
        item.done.wait()
        return item

    def flush(self):
        with self.lock:
            items, self.pending = self.pending, []
        by_window = {}
        for item in items:
            by_window.setdefault(item.window, []).append(item)
        for window, group in by_window.items():
            key = f"{window}/{new_request_id()}.jsonl"
            try:
                body = b"\n".join(i.body for i in group) + b"\n"
                s3.put_object(Bucket=self.bucket, Key=key, Body=body)
                self.batches_by_window.setdefault(window, []).append({"key": key, "count": len(group)})
                print(f"  stored {len(group)} readings -> s3://{self.bucket}/{key}")
            except Exception as e:
                for item in group:
                    item.error = e
            for item in group:
                item.done.set()

    def close_windows(self):
        current = window_of(time.time())
        for window in sorted(w for w in self.batches_by_window if w < current):
            batches = self.batches_by_window.pop(window)
            count = sum(b["count"] for b in batches)
            manifest = {"window": window, "count": count, "batches": batches}
            # Written last: its presence says the window is complete.
            s3.put_object(Bucket=self.bucket, Key=f"manifests/{window}.json", Body=json.dumps(manifest))
            print(f"  closed window {window}: {count} readings in {len(batches)} objects")

    def flush_forever(self):
        while True:
            time.sleep(FLUSH_SECONDS)
            self.flush()
            self.close_windows()
