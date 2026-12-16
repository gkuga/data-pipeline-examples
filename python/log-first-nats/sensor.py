import argparse
import asyncio
import json
import random
from datetime import datetime, timezone

from common import connect


async def main():
    parser = argparse.ArgumentParser(description="Publish fake sensor readings to the stream.")
    parser.add_argument("--devices", type=int, default=2)
    parser.add_argument("--count", type=int, default=3, help="readings per device")
    parser.add_argument("--interval", type=float, default=1.0, help="seconds between rounds")
    args = parser.parse_args()

    nc, js = await connect()
    for seq in range(args.count):
        for d in range(args.devices):
            device = f"sensor-{d + 1}"
            reading = {
                "device": device,
                "seq": seq,
                "value": round(random.uniform(18, 26), 1),
                "measured_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            }
            # The ack arrives only after the stream has stored the message.
            ack = await js.publish(f"sensors.{device}", json.dumps(reading).encode())
            print(f"sent {device} #{seq} -> stored as {ack.stream} seq {ack.seq}")
        await asyncio.sleep(args.interval)
    await nc.close()


if __name__ == "__main__":
    asyncio.run(main())
