import asyncio

import nats.errors

from common import STREAM, connect


async def main():
    nc, js = await connect()
    sub = await js.pull_subscribe("sensors.>", durable="processor", stream=STREAM)
    print("processor: reading durable consumer 'processor'")
    while True:
        try:
            msgs = await sub.fetch(10, timeout=5)
        except nats.errors.TimeoutError:
            continue
        for msg in msgs:
            print(f"  processed seq {msg.metadata.sequence.stream}: {msg.data.decode()}")
            await msg.ack_sync()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
