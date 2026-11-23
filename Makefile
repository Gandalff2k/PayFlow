COMPOSE := docker compose -f deploy/compose/compose.yaml

.PHONY: build lint test test-integration up down clean logs smoke

build:
	go build ./...

lint:
	golangci-lint run ./...

test:
	go test -race ./...

test-integration:
	go test -race -tags=integration ./...

up:
	$(COMPOSE) up -d --build --wait

down:
	$(COMPOSE) down

clean:
	$(COMPOSE) down -v --remove-orphans

logs:
	$(COMPOSE) logs -f

smoke:
	./scripts/smoke.sh
