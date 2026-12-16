import json
import posixpath
import sqlite3
from datetime import datetime

from botocore.exceptions import BotoCoreError, ClientError

from common import (IDEMPOTENT_BUCKET, IDEMPOTENT_GATEWAY_URL, JsonHandler, connect,
                    drop_response, register, s3, serve)


def key_for(reading):
    # Built only from what the edge sends, so a resend lands on the same key.
    # The prefix is the edge's measurement time, not the arrival time, for the same reason.
    minute = datetime.fromisoformat(reading["measured_at"]).strftime("%Y/%m/%d/%H%M")
    return f"{minute}/{reading['device']}-{reading['run']}-{reading['seq']:06d}.json"


class Handler(JsonHandler):
    def do_POST(self):
        body = self.read_body()
        key = key_for(json.loads(body))
        try:
            s3.put_object(Bucket=IDEMPOTENT_BUCKET, Key=key, Body=body)
        except (BotoCoreError, ClientError) as e:
            self.reply(503, {"error": f"storage error: {e}"})
            return
        try:
            request_id = posixpath.splitext(posixpath.basename(key))[0]
            register(connect(), request_id, IDEMPOTENT_BUCKET, key)
        except sqlite3.OperationalError as e:
            print(f"stored {key}; registration deferred: {e}")
            self.reply(202, {"key": key, "registered": False})
            return
        if drop_response():
            print(f"stored {key}; dropping the response")
            return
        print(f"stored {key}")
        self.reply(200, {"key": key, "registered": True})


if __name__ == "__main__":
    serve("idempotent gateway", IDEMPOTENT_GATEWAY_URL, Handler)
