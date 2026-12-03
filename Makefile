COMPOSE := docker compose -f deploy/compose/compose.yaml

.PHONY: build lint test test-integration up down clean logs smoke proto demo demo-stop fraud-report invariants load chaos chaos-up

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

# After smoke, a load run or a chaos experiment: no double charge, a balanced ledger, nothing stuck.
invariants:
	go run ./cmd/invariants

# k6 against a running stack (make up): SCENARIO=steady (200/s, 10 min), ramp (50→600/s), soak (150/s, 60 min).
load:
	SCENARIO=$(or $(SCENARIO),steady) ./scripts/load.sh

# The stack with toxiproxy in front of each bank, then the experiments under load (EXP=bank-down for one).
chaos-up:
	docker compose -f deploy/compose/compose.yaml -f deploy/compose/chaos.yaml up -d --build --wait

chaos:
	EXP=$(or $(EXP),all) ./scripts/chaos.sh
