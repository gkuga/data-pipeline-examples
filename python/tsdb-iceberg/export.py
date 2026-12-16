import argparse
import json
import time
import urllib.parse
import urllib.request
from datetime import datetime, timezone

import pyarrow as pa
from pyiceberg.expressions import EqualTo

from common import LAG_SECONDS, TABLE, VM_URL, WATERMARK, WINDOW_SECONDS, catalog


def iso(t):
    return datetime.fromtimestamp(t, timezone.utc).isoformat()


def fetch(start, end):
    """Raw samples with start <= ts < end, as {(device, ts): {"seq": ..., "temperature": ...}}."""
    query = urllib.parse.urlencode({
        "match[]": '{__name__=~"sensor_.+"}',
        "start": start,
        # The export range is inclusive at both ends.
        "end": f"{end - 0.001:.3f}",
    })
    rows, samples = {}, 0
    with urllib.request.urlopen(f"{VM_URL}/api/v1/export?{query}", timeout=30) as resp:
        for line in resp:
            series = json.loads(line)
            field = series["metric"]["__name__"].removeprefix("sensor_")
            device = series["metric"]["device"]
            for ts_ms, value in zip(series["timestamps"], series["values"]):
                rows.setdefault((device, ts_ms), {})[field] = value
                samples += 1
    return rows, samples


def to_arrow(rows, window_start, schema):
    keys = sorted(rows)
    return pa.table({
        "device": [d for d, _ in keys],
        "ts": [datetime.fromtimestamp(ts / 1000, timezone.utc) for _, ts in keys],
        "window_start": [datetime.fromtimestamp(window_start, timezone.utc)] * len(keys),
        "seq": [int(rows[k]["seq"]) if "seq" in rows[k] else None for k in keys],
        "temperature": [rows[k].get("temperature") for k in keys],
    }, schema=schema)


def export_window(table, start, overwrite):
    rows, samples = fetch(start, start + WINDOW_SECONDS)
    devices = sorted({d for d, _ in rows})
    print(f"  window {iso(start)}: {samples} samples from VictoriaMetrics -> {len(rows)} rows, devices {devices}")
    data = to_arrow(rows, start, table.schema().as_arrow())
    with table.transaction() as tx:
        if overwrite:
            tx.overwrite(data, overwrite_filter=EqualTo("window_start", iso(start)))
        elif len(data):
            tx.append(data)
        end = start + WINDOW_SECONDS
        if int(table.properties.get(WATERMARK, 0)) < end:
            tx.set_properties({WATERMARK: str(end)})


def main():
    p = argparse.ArgumentParser(description="Export closed windows from VictoriaMetrics to Iceberg")
    p.add_argument("--since", type=int, help="unix second to start from when nothing was exported yet")
    p.add_argument("--window", type=int, help="re-export the window starting at this unix second")
    args = p.parse_args()
    table = catalog().load_table(TABLE)
    closed_before = int(time.time()) - LAG_SECONDS

    if args.window is not None:
        start = args.window - args.window % WINDOW_SECONDS
        if start + WINDOW_SECONDS > closed_before:
            raise SystemExit(f"window {iso(start)} is not closed yet")
        print(f"re-exporting window {iso(start)}")
        export_window(table, start, overwrite=True)
        return

    start = int(table.properties.get(WATERMARK, 0))
    if not start:
        if args.since is None:
            raise SystemExit("nothing exported yet: pass --since <unix second>")
        start = args.since - args.since % WINDOW_SECONDS
    print(f"exporting {WINDOW_SECONDS}s windows from {iso(start)}, closed before {iso(closed_before)}")
    while start + WINDOW_SECONDS <= closed_before:
        export_window(table, start, overwrite=False)
        table = table.refresh()
        start += WINDOW_SECONDS


if __name__ == "__main__":
    main()
