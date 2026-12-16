import json
import posixpath
import sqlite3
from datetime import datetime, timezone

from botocore.exceptions import ClientError

from common import PRESIGN_BUCKET, PRESIGN_GATEWAY_URL, JsonHandler, connect, register, s3, serve
from register_gateway import new_request_id


class Handler(JsonHandler):
    def do_POST(self):
        if self.path == "/uploads":
            self.issue()
        elif self.path == "/uploads/complete":
            self.complete(json.loads(self.read_body())["key"])
        else:
            self.send_error(404)

    def issue(self):
        # The minute prefix is what the reconciler scans.
        key = f"{datetime.now(timezone.utc):%Y/%m/%d/%H%M}/{new_request_id()}.json"
        url = s3.generate_presigned_url(
            "put_object", Params={"Bucket": PRESIGN_BUCKET, "Key": key}, ExpiresIn=300
        )
        print(f"issued an upload URL for {key}")
        self.reply(200, {"key": key, "url": url})

    def complete(self, key):
        try:
            s3.head_object(Bucket=PRESIGN_BUCKET, Key=key)
        except ClientError:
            self.reply(409, {"error": f"{key} was not uploaded"})
            return
        request_id = posixpath.splitext(posixpath.basename(key))[0]
        try:
            register(connect(), request_id, PRESIGN_BUCKET, key)
        except sqlite3.OperationalError as e:
            self.reply(202, {"key": key, "registered": False, "error": str(e)})
            return
        print(f"completed {key}")
        self.reply(200, {"key": key, "registered": True})


if __name__ == "__main__":
    serve("presign gateway", PRESIGN_GATEWAY_URL, Handler)
