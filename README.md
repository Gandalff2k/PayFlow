# PayFlow
Payment orchestrator on Go

Small-scale payment orchestration platform: one-time payments, subscriptions, multi-bank failover,
antifraud, ledger, disputes, settlement. Design: [docs/sdd/payflow.md](docs/sdd/payflow.md),
decisions: [docs/adr](docs/adr/README.md).

## Run locally

Requirements: Go 1.27, Docker with Compose, golangci-lint v2.

```bash
make up       # Postgres, Kafka, Redis, Prometheus, Grafana, Jaeger, kafka-ui, payments x2
make smoke    # end-to-end check of the stack, then tears it down
make lint test
make down
```

| What | URL |
|---|---|
| payments replicas | http://localhost:18081/readyz, http://localhost:18082/readyz |
| Grafana | http://localhost:13000 |
| Prometheus | http://localhost:19090 |
| kafka-ui | http://localhost:18090 |
| Jaeger | http://localhost:16686 |
