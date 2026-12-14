import os

import boto3
from pyiceberg.schema import Schema
from pyiceberg.types import DoubleType, LongType, NestedField, StringType, TimestamptzType

from common import BUCKET, ENDPOINT, TABLE, catalog

SCHEMA = Schema(
    NestedField(1, "device", StringType(), required=True),
    NestedField(2, "ts", TimestamptzType(), required=True),
    NestedField(3, "window_start", TimestamptzType(), required=True),
    NestedField(4, "seq", LongType()),
    NestedField(5, "temperature", DoubleType()),
)

boto3.client("s3", endpoint_url=ENDPOINT).create_bucket(Bucket=BUCKET)
# The catalog points at files in moto, which forgets them on restart, so start it over too.
if os.path.exists("catalog.db"):
    os.remove("catalog.db")
cat = catalog()
cat.create_namespace("sensors")
cat.create_table(TABLE, schema=SCHEMA)
print(f"created s3://{BUCKET} and Iceberg table {TABLE}")
