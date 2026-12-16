import json
import time

from botocore.exceptions import BotoCoreError, ClientError

from batcher import Batcher
from common import HOT_QUEUE_NAME, SPLIT_BUCKET, SPLIT_GATEWAY_URL, JsonHandler, serve, sqs

batcher = None


def send_hot(reading):
    queue_url = sqs.get_queue_url(QueueName=HOT_QUEUE_NAME)["QueueUrl"]
    sqs.send_message(QueueUrl=queue_url, MessageBody=json.dumps(reading))


class Handler(JsonHandler):
    def do_POST(self):
        body = self.read_body()
        reading = json.loads(body) | {"received_at": time.time()}
        # The hot path does not wait for storage: that is the point of splitting.
        try:
            send_hot(reading)
            hot = True
        except (BotoCoreError, ClientError) as e:
            print(f"hot path failed: {e}; the reading is still archived")
            hot = False
        item = batcher.add(body)
        if item.error:
            self.reply(503, {"error": f"storage error: {item.error}", "hot": hot})
            return
        self.reply(200 if hot else 202, {"hot": hot, "window": item.window})


if __name__ == "__main__":
    batcher = Batcher(SPLIT_BUCKET)
    serve("split gateway", SPLIT_GATEWAY_URL, Handler)
