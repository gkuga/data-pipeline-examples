import argparse
import json
import os
import random
import sys
import threading
import time
import urllib.request
from datetime import datetime, timezone

from common import EDGE_BATCH_GATEWAY_URL

GATEWAY_URL = os.environ.get("EDGE_GATEWAY_URL", EDGE_BATCH_GATEWAY_URL)

WINDOW_SECONDS = int(os.environ.get("EDGE_WINDOW_SECONDS", "10"))
EDGE_DIR = os.environ.get("EDGE_DIR", "edge")
LOSE_BATCH_RATE = float(os.environ.get("LOSE_BATCH_RATE", "0"))


def say(line):
    # One write per line keeps the device threads from interleaving.
    sys.stdout.write(line + "\n")


def window_of(t):
    start = int(t) - int(t) % WINDOW_SECONDS
    return datetime.fromtimestamp(start, timezone.utc).strftime("%Y/%m/%d/%H%M%S")


class Edge:
    def __init__(self, device):
        self.device = device
        self.dir = os.path.join(EDGE_DIR, device)
        os.makedirs(self.dir, exist_ok=True)
        # The sequence number survives restarts, so a gap in it means lost readings.
        self.seq_path = os.path.join(self.dir, "seq")
        self.seq = int(open(self.seq_path).read()) if os.path.exists(self.seq_path) else 0

    def buffer_path(self, window):
        return os.path.join(self.dir, window.replace("/", "") + ".jsonl")

    def record(self):
        now = time.time()
        reading = {
            "device": self.device,
            "run": "edge",
            "seq": self.seq,
            "temperature": round(random.uniform(18, 26), 1),
            "measured_at": datetime.fromtimestamp(now, timezone.utc).isoformat(timespec="seconds"),
        }
        with open(self.buffer_path(window_of(now)), "a") as f:
            f.write(json.dumps(reading) + "\n")
            f.flush()
            os.fsync(f.fileno())
        self.seq += 1
        with open(self.seq_path, "w") as f:
            f.write(str(self.seq))

    def send_closed_windows(self):
        current = self.buffer_path(window_of(time.time()))
        for name in sorted(os.listdir(self.dir)):
            path = os.path.join(self.dir, name)
            if not name.endswith(".jsonl") or path == current:
                continue
            stamp = name.removesuffix(".jsonl")
            window = f"{stamp[:4]}/{stamp[4:6]}/{stamp[6:8]}/{stamp[8:]}"
            batch_id = f"{self.device}-{stamp}"
            if random.random() < LOSE_BATCH_RATE:
                os.remove(path)
                say(f"{self.device}: lost {batch_id} before sending it")
                continue
            body = open(path, "rb").read()
            req = urllib.request.Request(
                f"{GATEWAY_URL}/batches", data=body, method="POST",
                headers={"X-Batch-Id": batch_id, "X-Window": window},
            )
            try:
                with urllib.request.urlopen(req) as resp:
                    reply = json.load(resp)
            except Exception as e:
                say(f"{self.device}: sending {batch_id} failed: {e}; keeping it")
                return
            os.remove(path)
            registered = f" registered={reply['registered']}" if "registered" in reply else ""
            say(f"{self.device}: sent {batch_id} ({len(body.splitlines())} readings) -> {reply['key']}{registered}")

    def run(self, seconds):
        end = time.time() + seconds
        while time.time() < end:
            self.record()
            self.send_closed_windows()
            time.sleep(1)


def main():
    parser = argparse.ArgumentParser(description="Edge devices that buffer readings and send one batch per window.")
    parser.add_argument("--devices", type=int, default=2)
    parser.add_argument("--seconds", type=int, default=35, help="how long to run")
    args = parser.parse_args()
    say(f"{args.devices} edges: one reading a second, one batch every {WINDOW_SECONDS} s, buffered in {EDGE_DIR}/")
    edges = [Edge(f"sensor-{d + 1}") for d in range(args.devices)]
    threads = [threading.Thread(target=e.run, args=(args.seconds,)) for e in edges]
    for t in threads:
        t.start()
    for t in threads:
        t.join()


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
