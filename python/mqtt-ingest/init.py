import os

from common import BUCKET, DB_PATH, SCHEMA, connect, s3


def main():
    s3.create_bucket(Bucket=BUCKET)
    if os.path.exists(DB_PATH):
        os.remove(DB_PATH)
    connect().executescript(SCHEMA)
    print(f"bucket: {BUCKET}")
    print(f"database: {DB_PATH}")


if __name__ == "__main__":
    main()
