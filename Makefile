COMPOSE := docker compose -f deploy/compose/compose.yaml

.PHONY: build lint test test-integration test-integration-pgbouncer gitops-seal gitops-up up down clean logs smoke proto demo demo-stop fraud-report invariants load chaos chaos-up \
	k8s-tools k8s-up k8s-down k8s-lint tf-lint ansible-lint vm-up vm-tunnel vm-down cloud-up cloud-down k8s-smoke k8s-experiment k8s-load

build:
	go build ./...

lint:
	golangci-lint run ./...

test:
	go test -race ./...

test-integration:
	go test -race -tags=integration ./...

# The suites that touch Postgres hardest, through PgBouncer in transaction mode as on the cluster.
test-integration-pgbouncer:
	TEST_PGBOUNCER=1 go test -race -tags=integration ./internal/payments/... ./internal/platform/outbox/ \
		./internal/platform/idempotency/ ./internal/platform/scheduler/ ./internal/settlement/...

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

# A local k3d cluster with the whole stack: operators, Postgres, Kafka, monitoring, services.
# K8S_PROFILE=ci is CI's e2e cluster: no monitoring, one Postgres instance, small requests.
# AUTOSCALE=0 keeps every service at fixed replicas (the baseline of the autoscaling comparison).
k8s-up:
	./scripts/k8s-up.sh

# k3d, helm, kubectl, kubeconform, kubeseal, terraform, tflint at pinned versions, sha256-checked,
# into ~/.local/bin.
k8s-tools:
	./scripts/k8s-tools.sh

k8s-down:
	k3d cluster delete payflow

APPLICATION_SCHEMA = -schema-location default \
	-schema-location 'https://raw.githubusercontent.com/datreeio/CRDs-catalog/949aa8790a8382b195262b7b0655f7c91989fb62/{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json'

# The charts rendered and checked against the Kubernetes schemas; CRDs (CNPG, Strimzi,
# ServiceMonitor) are checked by the operators at install.
k8s-lint:
	helm lint deploy/helm/platform deploy/helm/payflow
	helm template platform deploy/helm/platform | kubeconform -strict -summary -ignore-missing-schemas
	helm template payflow deploy/helm/payflow | kubeconform -strict -summary -ignore-missing-schemas
	helm template platform deploy/helm/platform -f deploy/k8s/ci-platform.yaml | kubeconform -strict -summary -ignore-missing-schemas
	helm template payflow deploy/helm/payflow -f deploy/k8s/ci-payflow.yaml | kubeconform -strict -summary -ignore-missing-schemas
	helm lint deploy/gitops/apps
	helm template apps deploy/gitops/apps | kubeconform -strict -summary $(APPLICATION_SCHEMA)
	helm template apps deploy/gitops/apps --set profile=ci | kubeconform -strict -summary $(APPLICATION_SCHEMA)

k8s-smoke:
	./scripts/k8s-smoke.sh

# Under k6 at 200/s: EXP=rollout or EXP=pg-failover.
k8s-experiment:
	EXP=$(or $(EXP),rollout) ./scripts/k8s-experiment.sh

# k6 on the cluster, then a table per minute: SCENARIO=ramp (default), steady, soak.
k8s-load:
	SCENARIO=$(or $(SCENARIO),ramp) ./scripts/k8s-load.sh

# The Secrets the GitOps cluster runs with, encrypted into deploy/gitops/secrets. Only missing ones
# are made. Asks for a GitHub token that can read the private images.
gitops-seal:
	./scripts/k8s-secrets.sh seal

# An empty k3d cluster, then Argo CD installs everything from GitHub: what is pushed, with the images
# CI published. PROFILE=ci for the small one, REVISION for another branch.
gitops-up:
	./scripts/gitops-up.sh

# Syntax, types and references; a plan would need libvirt or a cloud token.
tf-lint:
	terraform fmt -check -diff -recursive deploy/terraform
	set -e; for root in deploy/terraform/*/; do \
		terraform -chdir=$$root init -backend=false -input=false >/dev/null; \
		terraform -chdir=$$root validate; \
		tflint --chdir=$$root; \
	done

ansible-lint:
	./scripts/ansible-tools.sh
	cd deploy/ansible && PATH="$$PWD/.venv/bin:$$PATH" ansible-lint --offline --strict

# A local VM from nothing to a green smoke; needs libvirt and port 18000 free (stop k3d first).
vm-up:
	./scripts/vm-up.sh

vm-tunnel:
	./scripts/vm-tunnel.sh

vm-down:
	./scripts/vm-down.sh

# The same on an EC2 server, billed until cloud-down. Both show Terraform's plan and wait for a yes.
cloud-up:
	./scripts/cloud-up.sh

cloud-down:
	./scripts/cloud-down.sh
