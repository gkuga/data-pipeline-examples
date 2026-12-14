PORT ?= 5055
FILE ?= sample/hello.txt
KEY ?= input/$(notdir $(FILE))

# moto accepts any credentials, but boto3 and the AWS CLI need some.
export AWS_ACCESS_KEY_ID ?= test
export AWS_SECRET_ACCESS_KEY ?= test
export AWS_DEFAULT_REGION ?= us-east-1
export AWS_ENDPOINT_URL ?= http://localhost:$(PORT)

ACCOUNT := 123456789012
DLQ_URL := $(AWS_ENDPOINT_URL)/$(ACCOUNT)/events-dlq

.PHONY: install server init put consume dlq clean

install:
	uv sync

server:
	uv run moto_server -p $(PORT)

# moto keeps everything in memory, so run this after every `make server`.
init:
	aws sqs create-queue --queue-name events-dlq >/dev/null
	aws sqs create-queue --queue-name events --attributes '{"VisibilityTimeout":"5","RedrivePolicy":"{\"deadLetterTargetArn\":\"arn:aws:sqs:$(AWS_DEFAULT_REGION):$(ACCOUNT):events-dlq\",\"maxReceiveCount\":\"3\"}"}' >/dev/null
	aws s3 mb s3://raw >/dev/null
	aws s3api put-bucket-notification-configuration --bucket raw --notification-configuration file://notification.json
	@echo "bucket raw -> queue events (DLQ events-dlq after 3 receives)"

put:
	aws s3 cp $(FILE) s3://raw/$(KEY)

consume:
	uv run python consumer.py

dlq:
	aws sqs receive-message --queue-url $(DLQ_URL) --max-number-of-messages 10 --query 'Messages[].Body' --output text

clean:
	rm -rf .venv
