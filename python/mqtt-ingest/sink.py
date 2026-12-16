import os
import time
import uuid
from datetime import datetime, timezone

import paho.mqtt.client as mqtt
from paho.mqtt.packettypes import PacketTypes
from paho.mqtt.properties import Properties

from common import BUCKET, MQTT_HOST, MQTT_PORT, connect, s3

CLIENT_ID = "mqtt-sink"
TOPIC = "sensors/+/readings"
BATCH_SIZE = int(os.environ.get("BATCH_SIZE", "10"))
BATCH_SECONDS = float(os.environ.get("BATCH_SECONDS", "5"))
SESSION_EXPIRY_SECONDS = 3600

pending = []


def on_connect(client, userdata, flags, reason_code, properties):
    print(f"sink: connected as {CLIENT_ID}, session present: {flags.session_present}")
    client.subscribe(TOPIC, qos=1)


def on_message(client, userdata, msg):
    pending.append(msg)


def flush(client, db):
    now = datetime.now(timezone.utc)
    key = f"{now:%Y/%m/%d/%H%M}/{now:%H%M%S}-{uuid.uuid4().hex[:8]}.jsonl"
    body = "".join(m.payload.decode() + "\n" for m in pending)
    s3.put_object(Bucket=BUCKET, Key=key, Body=body.encode())
    # A crash here leaves an object in S3 with no row; a reconciler that lists
    # the bucket would have to find it.
    db.execute(
        "INSERT INTO batches (key, count, status) VALUES (?, ?, 'registered')",
        (key, len(pending)),
    )
    # Only now may the broker forget the messages. Until the PUBACK they stay in
    # this client's session and are redelivered if the sink dies.
    for m in pending:
        client.ack(m.mid, m.qos)
    print(f"stored {len(pending)} readings -> s3://{BUCKET}/{key}")
    pending.clear()


def main():
    db = connect()
    client = mqtt.Client(
        mqtt.CallbackAPIVersion.VERSION2,
        client_id=CLIENT_ID,
        protocol=mqtt.MQTTv5,
        manual_ack=True,
    )
    client.on_connect = on_connect
    client.on_message = on_message
    props = Properties(PacketTypes.CONNECT)
    props.SessionExpiryInterval = SESSION_EXPIRY_SECONDS
    client.connect(MQTT_HOST, MQTT_PORT, clean_start=False, properties=props)
    print(f"sink: batching every {BATCH_SIZE} readings or {BATCH_SECONDS:g}s")

    first_at = None
    while True:
        rc = client.loop(timeout=0.5)
        if rc != mqtt.MQTT_ERR_SUCCESS:
            # Exit instead of storing a batch whose acks can no longer reach the
            # broker; the unacknowledged readings are redelivered to the next sink.
            raise SystemExit(f"sink: connection lost ({rc.name}), {len(pending)} readings not stored")
        if not pending:
            first_at = None
            continue
        first_at = first_at or time.monotonic()
        if len(pending) >= BATCH_SIZE or time.monotonic() - first_at >= BATCH_SECONDS:
            try:
                flush(client, db)
            except Exception as e:
                print(f"  store failed: {e}; keeping {len(pending)} readings unacknowledged")
                time.sleep(1)
                continue
            first_at = None


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
