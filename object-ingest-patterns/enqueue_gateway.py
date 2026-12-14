import json
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from botocore.exceptions import BotoCoreError, ClientError

from common import ENQUEUE_BUCKET, ENQUEUE_QUEUE_NAME, s3, sqs
from register_gateway import new_request_id


def enqueue(key):
    queue_url = sqs.get_queue_url(QueueName=ENQUEUE_QUEUE_NAME)["QueueUrl"]
    sqs.send_message(QueueUrl=queue_url, MessageBody=json.dumps({"bucket": ENQUEUE_BUCKET, "key": key}))


class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        if self.path != "/readings":
            self.send_error(404)
            return
        body = self.rfile.read(int(self.headers["Content-Length"]))
        # The minute prefix is what the reconciler scans.
        key = f"{datetime.now(timezone.utc):%Y/%m/%d/%H%M}/{new_request_id()}.json"
        try:
            s3.put_object(Bucket=ENQUEUE_BUCKET, Key=key, Body=body)
        except (BotoCoreError, ClientError) as e:
            print(f"rejected a reading: storage error: {e}")
            self.reply(503, {"error": f"storage error: {e}"})
            return
        reply = {"bucket": ENQUEUE_BUCKET, "key": key, "enqueued": True}
        try:
            enqueue(key)
            print(f"stored and enqueued {key}")
        except (BotoCoreError, ClientError) as e:
            print(f"stored {key}; enqueue failed: {e}")
            reply["enqueued"] = False
        self.reply(200 if reply["enqueued"] else 202, reply)

    def reply(self, status, payload):
        data = json.dumps(payload).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, *args):
        pass


def main():
    server = ThreadingHTTPServer(("localhost", 8082), Handler)
    print("enqueue gateway: listening on http://localhost:8082/readings")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
