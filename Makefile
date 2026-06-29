COMPOSE := docker compose -f platform/deploy/docker-compose.yml --env-file platform/deploy/.env

.PHONY: up down logs ps health test

up:
	$(COMPOSE) up -d

down:
	$(COMPOSE) down

logs:
	$(COMPOSE) logs -f

ps:
	$(COMPOSE) ps

health:
	$(COMPOSE) ps --format "table {{.Name}}\t{{.Status}}"

test:
	cd platform && uv run --no-editable pytest -v

sim:
	cd platform && uv run --no-editable python -m simulator.main
