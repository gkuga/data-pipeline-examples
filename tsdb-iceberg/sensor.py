import argparse
import random
import time
import urllib.request

from common import VMAGENT_URL


def reading(device, ts, seq):
    # Seeded by device and time, so sending the same range again sends identical samples.
    temperature = round(random.Random(f"{device}-{ts}").uniform(18, 26), 1)
    return f"sensor,device={device} temperature={temperature},seq={seq}i {ts * 10**9}"


def push(lines):
    req = urllib.request.Request(f"{VMAGENT_URL}/write", data="\n".join(lines).encode(), method="POST")
    urllib.request.urlopen(req, timeout=5).read()


def main():
    p = argparse.ArgumentParser(description="Fake sensors pushing Influx line protocol to vmagent")
    p.add_argument("--devices", default="sensor-1,sensor-2,sensor-3")
    p.add_argument("--count", type=int, default=0, help="samples per device; 0 = forever")
    p.add_argument("--start", type=int, help="unix second of the first sample; sends at once instead of live")
    args = p.parse_args()
    devices = args.devices.split(",")

    if args.start is not None:
        lines = [reading(d, args.start + i, i) for d in devices for i in range(args.count)]
        push(lines)
        print(f"sent {len(lines)} samples for {devices} from {args.start} to {args.start + args.count - 1}")
        return

    seq = 0
    while args.count == 0 or seq < args.count:
        ts = int(time.time())
        push([reading(d, ts, seq) for d in devices])
        if seq % 10 == 0:
            print(f"sent seq {seq} at {ts} for {len(devices)} devices")
        seq += 1
        time.sleep(ts + 1 - time.time())


if __name__ == "__main__":
    main()
