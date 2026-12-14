PATTERN ?= notify

# moto accepts any credentials, but boto3 needs some.
export AWS_ACCESS_KEY_ID ?= test
export AWS_SECRET_ACCESS_KEY ?= test
export AWS_DEFAULT_REGION ?= us-east-1
export AWS_ENDPOINT_URL ?= http://localhost:5055
export PYTHONUNBUFFERED := 1

.PHONY: install server init gateway register-gateway worker-notify worker-gateway worker-list \
	worker-register reconcile enqueue-gateway worker-enqueue enqueue-reconcile send db-outage \
	queue-outage idempotent-gateway spool-gateway batch-gateway worker-batch presign-gateway \
	outbox-gateway relay worker-outbox split-gateway worker-hot worker-archive edge-batch-gateway \
	edge ledger-gateway worker-ledger ledger-reconcile edge-ledger-gateway worker-edge-ledger \
	edge-ledger-reconcile edge-pull-gateway edge-pull worker-edge-pull duplicates status clean

install:
	uv sync

server:
	uv run moto_server -p 5055

# moto keeps everything in memory, so run this after every `make server`.
init:
	uv run python init.py

gateway:
	uv run python gateway.py

register-gateway:
	uv run python register_gateway.py

worker-notify:
	uv run python notify_worker.py

worker-gateway:
	uv run python gateway_worker.py

worker-list:
	uv run python list_worker.py

worker-register:
	uv run python register_worker.py

reconcile:
	uv run python reconcile.py

enqueue-gateway:
	uv run python enqueue_gateway.py

worker-enqueue:
	uv run python enqueue_worker.py

enqueue-reconcile:
	uv run python enqueue_reconcile.py

idempotent-gateway:
	uv run python idempotent_gateway.py

spool-gateway:
	uv run python spool_gateway.py

batch-gateway:
	uv run python batch_gateway.py

worker-batch:
	uv run python batch_worker.py

presign-gateway:
	uv run python presign_gateway.py

outbox-gateway:
	uv run python outbox_gateway.py

relay:
	uv run python relay.py

worker-outbox:
	QUEUE_NAME=outbox-events uv run python enqueue_worker.py

split-gateway:
	uv run python split_gateway.py

worker-hot:
	uv run python hot_worker.py

worker-archive:
	BUCKET=split-archive uv run python batch_worker.py

edge-batch-gateway:
	uv run python edge_batch_gateway.py

edge:
	uv run python edge.py $(ARGS)

ledger-gateway:
	uv run python ledger_gateway.py

worker-ledger:
	uv run python ledger_worker.py

ledger-reconcile:
	uv run python ledger_reconcile.py

edge-ledger-gateway:
	uv run python edge_ledger_gateway.py

worker-edge-ledger:
	uv run python edge_ledger_worker.py

edge-ledger-reconcile:
	uv run python edge_ledger_reconcile.py

edge-pull-gateway:
	uv run python edge_pull_gateway.py

edge-pull:
	EDGE_GATEWAY_URL=http://localhost:8092 EDGE_DIR=edge-pull uv run python edge.py $(ARGS)

worker-edge-pull:
	uv run python edge_pull_worker.py $(ARGS)

duplicates:
	uv run python count_duplicates.py $(BUCKET)

send:
	uv run python producer.py $(PATTERN) $(ARGS)

db-outage:
	uv run python db_outage.py 10

queue-outage:
	uv run python queue_outage.py 10 $(QUEUE)

status:
	@sqlite3 state.db "SELECT 'requests', status, count(*) FROM requests GROUP BY status; SELECT 'registrations', bucket, status, count(*) FROM registrations GROUP BY bucket, status; SELECT 'outbox', sent, count(*) FROM outbox GROUP BY sent; SELECT 'ledger', status, count(*) FROM ledger GROUP BY status; SELECT 'edge_ledger', status, count(*) FROM edge_ledger GROUP BY status; SELECT 'processed', bucket, count(*) FROM processed GROUP BY bucket; SELECT 'processed_batches', device, count(*) FROM processed_batches GROUP BY device; SELECT 'device_progress', device, processed_through FROM device_progress;"

clean:
	rm -rf .venv state.db spool edge edge-pull
