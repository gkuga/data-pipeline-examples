import json
import secrets
import sqlite3
import time
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from botocore.exceptions import BotoCoreError, ClientError

from common import REGISTER_BUCKET, connect, drop_response, s3
from common import register as register_row


def new_request_id():
    # Made here, not by the database, so the key can be written before the
    # database is reached. Nanoseconds first keeps the IDs time-sortable.
    return f"{time.time_ns():x}{secrets.token_hex(4)}"


def register(request_id, key):
    register_row(connect(), request_id, REGISTER_BUCKET, key)


class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        if self.path != "/readings":
            self.send_error(404)
            return
        body = self.rfile.read(int(self.headers["Content-Length"]))
        request_id = new_request_id()
        # The minute prefix is what the reconciler scans.
        key = f"{datetime.now(timezone.utc):%Y/%m/%d/%H%M}/{request_id}.json"
        try:
            s3.put_object(Bucket=REGISTER_BUCKET, Key=key, Body=body)
        except (BotoCoreError, ClientError) as e:
            print(f"rejected a reading: storage error: {e}")
            self.reply(503, {"error": f"storage error: {e}"})
            return
        try:
            register(request_id, key)
        except sqlite3.OperationalError as e:
            print(f"stored request_id {request_id}; registration deferred: {e}")
            self.reply(202, {"request_id": request_id, "registered": False})
            return
        if drop_response():
            print(f"stored request_id {request_id}; dropping the response")
            return
        print(f"accepted request_id {request_id}")
        self.reply(200, {"request_id": request_id, "registered": True})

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
    server = ThreadingHTTPServer(("localhost", 8081), Handler)
    print("register gateway: listening on http://localhost:8081/readings")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
