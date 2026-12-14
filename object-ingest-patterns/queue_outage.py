import sys
import time

from common import ENQUEUE_QUEUE_NAME, sqs
from init import create_enqueue_queue

seconds = float(sys.argv[1]) if len(sys.argv) > 1 else 10
sqs.delete_queue(QueueUrl=sqs.get_queue_url(QueueName=ENQUEUE_QUEUE_NAME)["QueueUrl"])
print(f"queue {ENQUEUE_QUEUE_NAME} gone for {seconds:g}s (stands in for a queue outage)")
time.sleep(seconds)
create_enqueue_queue()
print(f"queue {ENQUEUE_QUEUE_NAME} back")
