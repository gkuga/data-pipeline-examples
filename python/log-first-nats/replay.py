import asyncio

import nats.errors
from nats.js.api import AckPolicy, ConsumerConfig, DeliverPolicy

from common import STREAM, connect


async def main():
    nc, js = await connect()
    config = ConsumerConfig(deliver_policy=DeliverPolicy.ALL, ack_policy=AckPolicy.NONE)
    sub = await js.pull_subscribe("sensors.>", stream=STREAM, config=config)
    print(f"replay: {STREAM} from the first message with an ephemeral consumer")
    while True:
        try:
            msgs = await sub.fetch(100, timeout=2)
        except nats.errors.TimeoutError:
            break
        for msg in msgs:
            print(f"  seq {msg.metadata.sequence.stream}: {msg.data.decode()}")
        if msgs[-1].metadata.num_pending == 0:
            break
    await sub.unsubscribe()
    await nc.close()


if __name__ == "__main__":
    asyncio.run(main())
