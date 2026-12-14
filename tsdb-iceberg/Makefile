VM_VERSION := v1.158.0
VM_PLATFORM := darwin-arm64
VM_RELEASES := https://github.com/VictoriaMetrics/VictoriaMetrics/releases/download/$(VM_VERSION)
VM_PORT ?= 8430
VMAGENT_PORT ?= 8431
MOTO_PORT ?= 5058
DEDUP_INTERVAL ?= 1s

export VM_URL ?= http://localhost:$(VM_PORT)
export VMAGENT_URL ?= http://localhost:$(VMAGENT_PORT)
# moto accepts any credentials, but pyiceberg needs some.
export AWS_ACCESS_KEY_ID ?= test
export AWS_SECRET_ACCESS_KEY ?= test
export AWS_DEFAULT_REGION ?= us-east-1
export AWS_ENDPOINT_URL ?= http://localhost:$(MOTO_PORT)
export PYTHONUNBUFFERED := 1

.PHONY: install vm vmagent s3 init sensor export query clean

# $(1): archive name prefix, $(2): binary in the archive.
define fetch
	rm -rf .downloads/$(1) && mkdir -p .downloads/$(1) .bin
	cd .downloads/$(1) && curl -fsSLO $(VM_RELEASES)/$(1)-$(VM_PLATFORM)-$(VM_VERSION).tar.gz \
		&& curl -fsSLO $(VM_RELEASES)/$(1)-$(VM_PLATFORM)-$(VM_VERSION)_checksums.txt \
		&& grep ' $(1)-$(VM_PLATFORM)-$(VM_VERSION).tar.gz$$' $(1)-$(VM_PLATFORM)-$(VM_VERSION)_checksums.txt | shasum -a 256 -c \
		&& tar xzf $(1)-$(VM_PLATFORM)-$(VM_VERSION).tar.gz $(2) \
		&& grep ' $(2)$$' $(1)-$(VM_PLATFORM)-$(VM_VERSION)_checksums.txt | shasum -a 256 -c
	mv .downloads/$(1)/$(2) .bin/$(2)
	rm -rf .downloads/$(1)
endef

.bin/victoria-metrics-prod:
	$(call fetch,victoria-metrics,victoria-metrics-prod)

.bin/vmagent-prod:
	$(call fetch,vmutils,vmagent-prod)

install: .bin/victoria-metrics-prod .bin/vmagent-prod
	uv sync

vm: .bin/victoria-metrics-prod
	.bin/victoria-metrics-prod -httpListenAddr=:$(VM_PORT) -storageDataPath=$(CURDIR)/.vm-data \
		-dedup.minScrapeInterval=$(DEDUP_INTERVAL)

vmagent: .bin/vmagent-prod
	.bin/vmagent-prod -httpListenAddr=:$(VMAGENT_PORT) -remoteWrite.url=$(VM_URL)/api/v1/write \
		-remoteWrite.tmpDataPath=$(CURDIR)/.vmagent-data

s3:
	uv run moto_server -p $(MOTO_PORT)

# moto keeps everything in memory, so run this after every `make s3`.
init:
	uv run python init.py

sensor:
	uv run python sensor.py $(ARGS)

export:
	uv run python export.py $(ARGS)

query:
	uv run python query.py $(ARGS)

clean:
	rm -rf .venv .bin .downloads .vm-data .vmagent-data catalog.db
