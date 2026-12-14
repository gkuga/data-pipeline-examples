QOS ?= 1
MOTO_PORT ?= 5056

# moto accepts any credentials, but boto3 needs some.
export AWS_ACCESS_KEY_ID ?= test
export AWS_SECRET_ACCESS_KEY ?= test
export AWS_DEFAULT_REGION ?= us-east-1
export AWS_ENDPOINT_URL ?= http://localhost:$(MOTO_PORT)
export PYTHONUNBUFFERED := 1

MOSQUITTO ?= /opt/homebrew/sbin/mosquitto

.PHONY: install broker server init sink worker send status clean

install:
	uv sync

# Persistent sessions and queued messages live in data/ across broker restarts.
broker:
	mkdir -p data
	$(MOSQUITTO) -c mosquitto.conf

server:
	uv run moto_server -p $(MOTO_PORT)

# moto keeps everything in memory, so run this after every `make server`.
init:
	uv run python init.py

sink:
	uv run python sink.py

worker:
	uv run python worker.py

send:
	uv run python sensor.py --qos $(QOS) $(ARGS)

status:
	@sqlite3 state.db "SELECT status, count(*), sum(count) FROM batches GROUP BY status;"

clean:
	rm -rf .venv state.db data
