COMPOSE := docker compose -f deploy/compose/compose.yaml

.PHONY: build lint test test-integration up down clean logs smoke proto demo demo-stop fraud-report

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

# Regenerates Go code from api/proto; CI fails when the committed code differs.
proto:
	go tool buf lint
	go tool buf generate

demo: up
	./scripts/demo.sh start

demo-stop:
	./scripts/demo.sh stop

# Precision, recall and false-positive rate per antifraud rule version, from a running stack.
fraud-report:
	go run ./cmd/fraudreport
