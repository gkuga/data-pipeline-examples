NATS_SERVER_VERSION := v2.12.4
NATS_PORT ?= 4223
MOTO_PORT ?= 5057

export NATS_URL ?= nats://localhost:$(NATS_PORT)
# moto accepts any credentials, but boto3 needs some.
export AWS_ACCESS_KEY_ID ?= test
export AWS_SECRET_ACCESS_KEY ?= test
export AWS_DEFAULT_REGION ?= us-east-1
export AWS_ENDPOINT_URL ?= http://localhost:$(MOTO_PORT)
export PYTHONUNBUFFERED := 1

.PHONY: install nats s3 init sensor processor archiver replay clean

# The last nats-server release whose go.mod accepts Go 1.24; GOTOOLCHAIN=local
# stops go from downloading a newer toolchain instead.
.bin/nats-server:
	GOTOOLCHAIN=local GOBIN=$(CURDIR)/.bin go install github.com/nats-io/nats-server/v2@$(NATS_SERVER_VERSION)

install: .bin/nats-server
	uv sync

nats: .bin/nats-server
	.bin/nats-server -js -p $(NATS_PORT) -sd $(CURDIR)/.jetstream

s3:
	uv run moto_server -p $(MOTO_PORT)

# moto keeps everything in memory, so run this after every `make s3`.
init:
	uv run python init.py

sensor:
	uv run python sensor.py $(ARGS)

processor:
	uv run python processor.py

archiver:
	uv run python archiver.py

replay:
	uv run python replay.py

clean:
	rm -rf .venv .bin .jetstream
