import json
from datetime import datetime, timezone

from botocore.exceptions import BotoCoreError, ClientError

from common import EDGE_PULL_BUCKET, EDGE_PULL_GATEWAY_URL, JsonHandler, drop_response, s3, serve


def key_for(device, batch_id):
    # The minute the gateway received the batch, so the worker's listing always sees it,
    # however long the edge held it. A resend in a later minute is a second copy under
    # another key; the worker skips it by batch ID.
    return f"{datetime.now(timezone.utc):%Y/%m/%d/%H%M}/{device}/{batch_id}.jsonl"


class Handler(JsonHandler):
    def do_POST(self):
        batch_id = self.headers["X-Batch-Id"]
        body = self.read_body()
        device = json.loads(body.splitlines()[0])["device"]
        key = key_for(device, batch_id)
        try:
            s3.put_object(Bucket=EDGE_PULL_BUCKET, Key=key, Body=body)
        except (BotoCoreError, ClientError) as e:
            self.reply(503, {"error": f"storage error: {e}"})
            return
        if drop_response():
            print(f"stored {key}; dropping the response")
            return
        print(f"stored {key} ({len(body.splitlines())} readings)")
        self.reply(200, {"key": key})


if __name__ == "__main__":
    serve("edge pull gateway", EDGE_PULL_GATEWAY_URL, Handler)
