import json
import sys
from collections import Counter

from common import s3

bucket = sys.argv[1]
readings = Counter()
objects = 0
for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket):
    for obj in page.get("Contents", []):
        objects += 1
        body = s3.get_object(Bucket=bucket, Key=obj["Key"])["Body"].read()
        for line in body.splitlines():
            r = json.loads(line)
            readings[(r["device"], r["run"], r["seq"])] += 1
repeated = {k: n for k, n in readings.items() if n > 1}
print(f"{bucket}: {objects} objects, {sum(readings.values())} readings, "
      f"{len(readings)} distinct, {len(repeated)} stored more than once")
for (device, run, seq), n in sorted(repeated.items()):
    print(f"  {device} run {run} seq {seq}: {n} copies")
