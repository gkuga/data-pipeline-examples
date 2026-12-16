from batcher import Batcher
from common import BATCH_BUCKET, BATCH_GATEWAY_URL, JsonHandler, serve

batcher = None


class Handler(JsonHandler):
    def do_POST(self):
        # Answering before the batch is stored would leave the gateway's memory as the only copy.
        item = batcher.add(self.read_body())
        if item.error:
            self.reply(503, {"error": f"storage error: {item.error}"})
            return
        self.reply(200, {"window": item.window})


if __name__ == "__main__":
    batcher = Batcher(BATCH_BUCKET)
    serve("batch gateway", BATCH_GATEWAY_URL, Handler)
