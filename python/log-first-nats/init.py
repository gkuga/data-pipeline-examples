import asyncio

from nats.js.api import StorageType, StreamConfig

from common import ARCHIVE_BUCKET, STREAM, SUBJECTS, connect, s3


async def main():
    nc, js = await connect()
    # Creating a stream that already exists with the same config is a no-op, so
    # this can be rerun after restarting moto without losing the stream.
    info = await js.add_stream(StreamConfig(name=STREAM, subjects=SUBJECTS, storage=StorageType.FILE))
    await nc.close()
    s3.create_bucket(Bucket=ARCHIVE_BUCKET)
    print(f"stream: {STREAM} on {', '.join(SUBJECTS)} ({info.state.messages} messages)")
    print(f"bucket: {ARCHIVE_BUCKET}")


if __name__ == "__main__":
    asyncio.run(main())
