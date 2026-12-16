import os
import threading
import time

from common import SPOOL_BUCKET, SPOOL_GATEWAY_URL, JsonHandler, connect, register, s3, serve
from register_gateway import new_request_id

SPOOL_DIR = os.environ.get("SPOOL_DIR", "spool")


def spool(body):
    spool_id = new_request_id()
    tmp = os.path.join(SPOOL_DIR, f".{spool_id}.tmp")
    with open(tmp, "wb") as f:
        f.write(body)
        f.flush()
        os.fsync(f.fileno())
    # The rename makes a half-written file invisible to the uploader.
    os.replace(tmp, os.path.join(SPOOL_DIR, f"{spool_id}.json"))
    return spool_id


def upload_forever():
    db = connect()
    while True:
        for name in sorted(n for n in os.listdir(SPOOL_DIR) if n.endswith(".json")):
            path = os.path.join(SPOOL_DIR, name)
            try:
                with open(path, "rb") as f:
                    s3.put_object(Bucket=SPOOL_BUCKET, Key=name, Body=f.read())
                register(db, name, SPOOL_BUCKET, name)
            except Exception as e:
                print(f"  upload of {name} failed: {e}; keeping it in {SPOOL_DIR}/")
                break
            os.remove(path)
            print(f"  uploaded {name}")
        time.sleep(1)


class Handler(JsonHandler):
    def do_POST(self):
        spool_id = spool(self.read_body())
        print(f"spooled {spool_id}")
        self.reply(200, {"spool_id": spool_id})


if __name__ == "__main__":
    os.makedirs(SPOOL_DIR, exist_ok=True)
    threading.Thread(target=upload_forever, daemon=True).start()
    serve("spool gateway", SPOOL_GATEWAY_URL, Handler)
