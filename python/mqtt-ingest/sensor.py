import argparse
import json
import random
import time
from datetime import datetime, timezone

import paho.mqtt.client as mqtt

from common import MQTT_HOST, MQTT_PORT


def main():
    parser = argparse.ArgumentParser(description="Publish fake sensor readings over MQTT.")
    parser.add_argument("--qos", type=int, choices=(0, 1), default=1)
    parser.add_argument("--devices", type=int, default=2)
    parser.add_argument("--count", type=int, default=3, help="readings per device")
    parser.add_argument("--interval", type=float, default=0.5, help="seconds between rounds")
    args = parser.parse_args()

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, protocol=mqtt.MQTTv5)
    client.connect(MQTT_HOST, MQTT_PORT)
    client.loop_start()
    for seq in range(args.count):
        for d in range(args.devices):
            device = f"sensor-{d + 1}"
            reading = {
                "device": device,
                "seq": seq,
                "value": round(random.uniform(18, 26), 1),
                "measured_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            }
            info = client.publish(f"sensors/{device}/readings", json.dumps(reading), qos=args.qos)
            # QoS 1 returns once the broker sends PUBACK; QoS 0 once the bytes leave the socket.
            info.wait_for_publish()
            print(f"sent {device} #{seq} qos={args.qos}")
        time.sleep(args.interval)
    client.loop_stop()
    client.disconnect()


if __name__ == "__main__":
    main()
