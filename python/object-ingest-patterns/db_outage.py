import sqlite3
import sys
import time

from common import DB_PATH

seconds = float(sys.argv[1]) if len(sys.argv) > 1 else 10
db = sqlite3.connect(DB_PATH, isolation_level=None)
db.execute("BEGIN EXCLUSIVE")
print(f"database locked for {seconds:g}s (stands in for an RDB outage)")
time.sleep(seconds)
db.execute("ROLLBACK")
print("database unlocked")
