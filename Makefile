# Riptide. Everything runs through this file.
SHELL := /bin/bash
.DEFAULT_GOAL := help

COMPOSE := docker compose -f infra/docker-compose.yml
LIVE_SECONDS ?= 300

.PHONY: help setup lint format test up demo replay live report down ps logs

help: ## list the targets
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F ':.*## ' '{printf "  make %-8s %s\n", $$1, $$2}'

setup: ## install Python 3.12 and the dependencies with uv
	uv sync --frozen

lint: ## ruff: lint and formatting check
	uv run ruff check .
	uv run ruff format --check .

format: ## ruff: apply formatting and safe fixes
	uv run ruff check --fix .
	uv run ruff format .

test: ## unit tests (no Docker needed)
	uv run pytest

up: ## build and start the stack, wait until the Flink job runs
	$(COMPOSE) up -d --build
	uv run python -m pipeline.tools.wait_ready

demo: ## fresh stack, replay the capture, check ClickHouse against the Python reference
	$(MAKE) down
	$(MAKE) up
	uv run pytest -m integration -v
	@echo "demo passed: ClickHouse matches the reference. The stack is still up (make down to stop)."

replay: ## replay the capture at recorded speed, dated now (offline demo for the dashboard)
	uv run python -m pipeline.replay --speed 1 --rebase

live: ## run the real collector for LIVE_SECONDS (default 300), then report measured numbers
	$(MAKE) up
	$(COMPOSE) --profile live up -d collector
	@echo "collecting live public trades for $(LIVE_SECONDS) s ..."
	@uv run python -m pipeline.tools.live_report --seconds $(LIVE_SECONDS); status=$$?; \
		$(COMPOSE) --profile live stop collector; \
		echo "collector stopped. The stack is still up (make down to stop)."; \
		exit $$status

report: ## print the pipeline numbers of the last 5 minutes and container memory
	uv run python -m pipeline.tools.live_report --seconds 0

down: ## stop and remove this project's containers, network and volumes (nothing else)
	$(COMPOSE) --profile live down --volumes --remove-orphans

ps: ## show the containers of this project
	$(COMPOSE) --profile live ps -a

logs: ## follow the logs
	$(COMPOSE) --profile live logs -f --tail 50

# ---------------------------------------------------------------------------------------
# Dashboard (web/): Next.js, through pnpm. It listens on http://localhost:3102.

.PHONY: web-setup web-dev web-build web-start web-check web-record web-screenshots

web-setup: ## dashboard: install the Node dependencies with pnpm
	cd web && pnpm install --frozen-lockfile

web-dev: ## dashboard: development server on http://localhost:3102
	cd web && pnpm dev

web-build: ## dashboard: production build
	cd web && pnpm build

web-start: ## dashboard: serve the production build on http://localhost:3102
	cd web && pnpm start

web-check: ## dashboard: lint, typecheck, unit tests and production build
	cd web && pnpm lint && pnpm typecheck && pnpm test && pnpm build

web-record: ## dashboard: record a session from the gateway into web/public/recorded (run next to make replay)
	cd web && pnpm record-session

web-screenshots: ## dashboard: screenshots of every page with headless Chromium (the site must be running)
	cd web && pnpm screenshots
