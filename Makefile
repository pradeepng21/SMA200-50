# Thin wrappers around docker compose and the trendpipe CLI.
# Every target has a plain command behind it, so nothing here needs make to run.

COMPOSE ?= docker compose
CLI      = $(COMPOSE) run --rm cli
CODE_VERSION ?= $(shell git rev-parse --short=12 HEAD 2>/dev/null || echo dev)
export CODE_VERSION

.PHONY: help up down reset logs init migrate status universe backfill ingest dq dq-recheck backtest advance bench \
        replay live-status live-reset kill-consumer start-consumer compare health psql test

FROM ?= 2026-12-01
TO   ?= 2026-12-14

help:  ## list targets
	@grep -E '^[a-z-]+:.*##' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-10s %s\n", $$1, $$2}'

up:  ## build and start everything, then migrate and load the universe
	$(COMPOSE) up -d --build
	$(COMPOSE) logs init

down:  ## stop containers (data is kept)
	$(COMPOSE) down

reset:  ## stop containers and delete the database volume
	$(COMPOSE) down -v

logs:  ## follow service logs
	$(COMPOSE) logs -f

init:  ## migrate and load the universe (idempotent)
	$(CLI) init

migrate:  ## apply pending migrations
	$(CLI) db migrate

status:  ## show migration status
	$(CLI) db status

universe:  ## load the NIFTY 50 snapshot from config
	$(CLI) universe load

backfill: ingest  ## load 2015 to today (same command as ingest: it fetches only what is missing)

ingest:  ## fetch missing daily bars, run DQ, rebuild the clean layer
	$(CLI) ingest

dq:  ## data-quality report
	$(CLI) dq report

dq-recheck:  ## re-run all checks over stored history
	$(CLI) dq recheck

backtest:  ## batch run over the whole history, stored with lineage
	$(CLI) backtest

advance:  ## extend a run incrementally: make advance RUN=<run id>
	$(CLI) advance --run $(RUN)

bench:  ## scale test: real universe plus 500 and 2000 synthetic symbols
	$(CLI) bench --symbols 500 2000

replay:  ## stream sessions to Kafka with harmless chaos: make replay FROM=2026-12-01 TO=2026-12-14
	$(CLI) replay --from $(FROM) --to $(TO) --chaos --speed 1

live-status:  ## the live run: sessions, orders, lag, stream events
	$(CLI) live status

live-reset:  ## start the live simulation over: stop consumer, close run, recreate topics, start consumer
	$(COMPOSE) stop consumer
	$(CLI) live stop
	$(CLI) topics reset
	$(COMPOSE) up -d consumer

kill-consumer:  ## SIGKILL the consumer, mid-stream if a replay is running
	$(COMPOSE) kill consumer

start-consumer:  ## start it again; it resumes from its stored offsets
	$(COMPOSE) up -d consumer

compare:  ## compare two runs row by row: make compare A=<run> B=<run>
	$(CLI) compare $(A) $(B)

health:  ## the API's health report
	curl -s localhost:$${API_HOST_PORT:-8000}/health

psql:  ## open psql in the database container
	$(COMPOSE) exec db sh -c 'psql -U "$$POSTGRES_USER" -d "$$POSTGRES_DB"'

test: .env  ## run the test suite on the host against the compose database
	REQUIRE_DB=1 python -m pytest

.env:  # the test settings (TEST_DATABASE_URL): copied once from the example, never overwritten
	cp .env.example .env
