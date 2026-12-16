import os

from pyiceberg.catalog.sql import SqlCatalog

VM_URL = os.environ.get("VM_URL", "http://localhost:8430")
VMAGENT_URL = os.environ.get("VMAGENT_URL", "http://localhost:8431")
ENDPOINT = os.environ.get("AWS_ENDPOINT_URL", "http://localhost:5058")
BUCKET = "iceberg-warehouse"
TABLE = "sensors.readings"
WINDOW_SECONDS = int(os.environ.get("WINDOW_SECONDS", "60"))
LAG_SECONDS = int(os.environ.get("LAG_SECONDS", "30"))
WATERMARK = "exported-through"


def catalog():
    return SqlCatalog(
        "local",
        uri="sqlite:///catalog.db",
        warehouse=f"s3://{BUCKET}",
        **{
            "s3.endpoint": ENDPOINT,
            "s3.access-key-id": os.environ.get("AWS_ACCESS_KEY_ID", "test"),
            "s3.secret-access-key": os.environ.get("AWS_SECRET_ACCESS_KEY", "test"),
            "s3.region": os.environ.get("AWS_DEFAULT_REGION", "us-east-1"),
        },
    )
