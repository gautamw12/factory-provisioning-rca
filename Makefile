.DEFAULT_GOAL := help
COMPOSE := docker compose
HOURS ?= 24
FAULT ?= schema_drift
DURATION ?= 150

.PHONY: help up down clean ps logs stats psql test lint e2e drill report inspect

help:
	@echo "make up        build and start the stack"
	@echo "make down      stop containers, keep data"
	@echo "make clean     stop containers and delete all data volumes"
	@echo "make ps        container status"
	@echo "make logs      follow pipeline warnings and errors"
	@echo "make stats     simulator throughput and response codes"
	@echo "make psql      read-only SQL shell"
	@echo "make drill     run one fault drill   FAULT=$(FAULT) DURATION=$(DURATION)"
	@echo "make report    write reports/sla-report.xlsx   HOURS=$(HOURS)"
	@echo "make test      unit and UAT suites"
	@echo "make e2e       fault drills and MCP checks against the running stack (about 15 min)"
	@echo "make lint      ruff and shellcheck"
	@echo "make inspect   open the MCP inspector against the triage server"

up:
	$(COMPOSE) up -d --build
	@echo "gateway http://localhost:8080  faults http://localhost:8090/faults"
	@echo "grafana http://localhost:3000  mcp http://localhost:8765/mcp"

down:
	$(COMPOSE) down

clean:
	$(COMPOSE) down -v

ps:
	$(COMPOSE) ps

logs:
	cli/tail-errors.sh -f

stats:
	cli/faultctl.sh stats

psql:
	$(COMPOSE) exec postgres psql -U triage_ro -d provisioning

drill:
	cli/drill.sh $(FAULT) $(DURATION)

report:
	mkdir -p reports
	$(COMPOSE) exec -T validator python -m provisioning.sla_report --hours $(HOURS) --out - > reports/sla-report.xlsx
	@echo "wrote reports/sla-report.xlsx"

test:
	python -m pytest

e2e:
	python -m pytest tests/e2e -m e2e -v

lint:
	ruff check src tests
	ruff format --check src tests
	shellcheck cli/*.sh

inspect:
	npx @modelcontextprotocol/inspector python -m triage_mcp
