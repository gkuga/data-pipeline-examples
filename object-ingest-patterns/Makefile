PATTERN ?= notify

# moto accepts any credentials, but boto3 needs some.
export AWS_ACCESS_KEY_ID ?= test
export AWS_SECRET_ACCESS_KEY ?= test
export AWS_DEFAULT_REGION ?= us-east-1
export AWS_ENDPOINT_URL ?= http://localhost:5055
export PYTHONUNBUFFERED := 1

.PHONY: install server init gateway register-gateway worker-notify worker-gateway worker-list \
	worker-register reconcile enqueue-gateway worker-enqueue enqueue-reconcile send db-outage \
	queue-outage status clean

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

send:
	uv run python producer.py $(PATTERN) $(ARGS)

db-outage:
	uv run python db_outage.py 10

queue-outage:
	uv run python queue_outage.py 10

status:
	@sqlite3 state.db "SELECT 'requests', status, count(*) FROM requests GROUP BY status; SELECT 'registrations', status, count(*) FROM registrations GROUP BY status; SELECT 'processed', bucket, count(*) FROM processed GROUP BY bucket;"

clean:
	rm -rf .venv state.db
