import json
import sqlite3

from botocore.exceptions import BotoCoreError, ClientError

from common import (EDGE_BATCH_BUCKET, EDGE_BATCH_GATEWAY_URL, JsonHandler, connect, drop_response,
                    register, s3, serve)


def key_for(batch_id, window):
    # Both come from the edge, so a resent batch lands on the same key.
    # The minute prefix is what the reconciler scans.
    return f"{window[:15]}/{batch_id}.jsonl"


class Handler(JsonHandler):
    def do_POST(self):
        batch_id = self.headers["X-Batch-Id"]
        window = self.headers["X-Window"]
        body = self.read_body()
        key = key_for(batch_id, window)
        try:
            s3.put_object(Bucket=EDGE_BATCH_BUCKET, Key=key, Body=body)
        except (BotoCoreError, ClientError) as e:
            self.reply(503, {"error": f"storage error: {e}"})
            return
        try:
            register(connect(), batch_id, EDGE_BATCH_BUCKET, key)
        except sqlite3.OperationalError as e:
            print(f"stored {key}; registration deferred: {e}")
            self.reply(202, {"key": key, "registered": False})
            return
        if drop_response():
            print(f"stored {key}; dropping the response")
            return
        print(f"stored {key} ({len(body.splitlines())} readings)")
        self.reply(200, {"key": key, "registered": True})


if __name__ == "__main__":
    serve("edge batch gateway", EDGE_BATCH_GATEWAY_URL, Handler)
