export PATTERN ?= A
export CRASH_AFTER_PUT_RATE ?= 0
export SLOW_MARKER_RATE ?= 0
export CLIENT_TIMEOUT ?= 5

.PHONY: run outage up report clean

run: up
	docker compose run --rm -T cli client
	$(MAKE) report

outage: up
	docker compose run --rm -T cli client & \
	sleep 3; docker compose stop mysql; sleep 10; docker compose start mysql; \
	wait
	$(MAKE) report

up:
	docker compose down -v
	docker compose up -d --build --wait gateway worker

# The worker of A and B leaves stuck rows alone for 10 s; wait until it has had its turn.
report:
	sleep 15
	docker compose run --rm -T cli report

clean:
	docker compose down -v --rmi local
