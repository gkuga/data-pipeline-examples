import sys
import time

from common import ENQUEUE_QUEUE_NAME, sqs
from init import create_queue

seconds = float(sys.argv[1]) if len(sys.argv) > 1 else 10
name = sys.argv[2] if len(sys.argv) > 2 else ENQUEUE_QUEUE_NAME
sqs.delete_queue(QueueUrl=sqs.get_queue_url(QueueName=name)["QueueUrl"])
print(f"queue {name} gone for {seconds:g}s (stands in for a queue outage)")
time.sleep(seconds)
create_queue(name)
print(f"queue {name} back")
