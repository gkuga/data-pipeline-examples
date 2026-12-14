import json
import sqlite3
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from common import GATEWAY_BUCKET, connect, s3


def ingest(body):
    db = connect()
    request_id = db.execute("INSERT INTO requests (status) VALUES ('pending')").lastrowid
    key = f"requests/{request_id:08d}.json"
    s3.put_object(Bucket=GATEWAY_BUCKET, Key=key, Body=body)
    db.execute("UPDATE requests SET status = 'uploaded', key = ? WHERE id = ?", (key, request_id))
    return request_id


class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        if self.path != "/readings":
            self.send_error(404)
            return
        body = self.rfile.read(int(self.headers["Content-Length"]))
        try:
            request_id = ingest(body)
        except sqlite3.OperationalError as e:
            print(f"rejected a reading: database error: {e}")
            self.reply(503, {"error": f"database error: {e}"})
            return
        print(f"accepted request_id {request_id}")
        self.reply(200, {"request_id": request_id})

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
    server = ThreadingHTTPServer(("localhost", 8080), Handler)
    print("gateway: listening on http://localhost:8080/readings")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
