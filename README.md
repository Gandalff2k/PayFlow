# PayFlow

[![ci](https://github.com/Gandalff2k/PayFlow/actions/workflows/ci.yml/badge.svg)](https://github.com/Gandalff2k/PayFlow/actions/workflows/ci.yml)

A small-scale payment orchestration platform in Go, built to work through the failure modes that
matter in payments. It covers:
- one-time payments and subscriptions;
- several acquiring banks with failover;
- a card vault and real-time antifraud;
- a double-entry ledger;
- disputes, settlement and payouts.

Banks, merchants and customers are simulated. Only test card numbers ever enter the system.

**Core properties:**
- **No double charges.** A bank that times out leaves the payment unknown, not failed.
- **No lost events.** Every event leaves through an outbox written with the state.
- **An exact ledger.** Every posting balances.
- **Checked under load and faults**, not assumed: see [Measured](#measured).

## Services

| Service | What it does | Storage |
|---|---|---|
| **payments** | Runs one payment step by step: idempotency, vault, antifraud, bank choice, charge, failover, timeout inquiry, refunds, customer erasure | Postgres, event-sourced |
| **vault** | Encrypts cards, issues tokens, detokenizes for payments only | Postgres (AES-GCM, rotatable keys) |
| **antifraud** | Approve, decline or 3DS within 50 ms. Rules are data, with versions and shadow mode; it also keeps a score, velocity counters and a device/card link graph | Postgres, Redis |
| **billing** | Subscriptions, renewals, retry strategies (fixed or by decline reason) | Postgres |
| **ledger** | Double-entry journal; merchant balances: pending, available, reserved, in transit | Postgres, append-only |
| **webhooks** | Signed delivery to merchants with retries | Postgres |
| **disputes** | Chargeback saga from notice to outcome, with deadlines and compensation | Postgres |
| **settlement** | Reconciles bank files with the ledger line by line; pays merchants out | Postgres |
| bank-sim, merchant-sim, trafficgen, console | Fake banks (chargebacks, settlement files, 3DS ACS), a fake merchant, legit and fraud traffic, a plain HTML console | — |

Every service owns its database, and none reads another's tables. Data crosses boundaries only
through APIs and Kafka events.

## How a payment works

1. **Idempotency.** `POST /v1/payments` with an `Idempotency-Key`:
   - the same key and body return the stored response;
   - a different body returns 422;
   - a request still running returns 409.
2. **Card and fraud check.**
   - The card token is detokenized through vault (200 ms deadline).
   - antifraud `Check` runs over gRPC (50 ms deadline). When it is down, the merchant's policy
     decides: fail open or fail closed.
   - antifraud may ask for 3DS. The result is read from the issuer's ACS, never from the customer.
3. **Bank choice.** The bank comes from the currency's route. A bank is skipped when its circuit
   breaker is open or its bulkhead (charges in flight in this replica) is full.
4. **Charge.** Each attempt has its own idempotency key. Then, depending on the outcome:
   - a soft decline another bank may not give fails over to the next bank, within a 5 s budget;
   - `insufficient_funds` and hard declines end the payment;
   - **a timeout does not fail over.** The outcome is unknown, so a second bank could charge twice.
     The payment stays `processing` and is resolved by scheduled inquiries. After the last
     inconclusive one it is reversed, and the reversal tombstones the attempt at the bank, so a
     late original charges nothing.
5. **Events.** The domain events and the integration events are written in one transaction:
   events to the event store, integration events to the outbox.

**Renewals** are choreographed: billing, payments, ledger and webhooks each react to events on
their own.

**Disputes** are an orchestrated saga:
- the funds are frozen, the merchant is asked, the response is submitted;
- after the outcome the funds are released or debited;
- each step is a row written before its call.

**Settlement:**
- a capture credits the merchant's *pending* balance;
- only a matching line in the bank's file makes it *available*, so the platform never pays out
  money the bank has not paid.

## Design decisions

| Decision | Why |
|---|---|
| Transactional outbox, inbox dedup on consumers | A state change and its event commit together, so nothing is lost or doubled between Postgres and Kafka. Relays in every replica claim rows with `FOR UPDATE SKIP LOCKED` and keep order per aggregate |
| Event sourcing only in payments | "What happened, in what order" is the question in disputes and double-charge investigations. A payment has 5–15 events. Other services use plain tables |
| Per-type event schema versions with upcasters | Old events stay readable without migrating the store |
| Crypto-shredding for customer data | Customer data is sealed with a key per customer. Erasure deletes the key, so an append-only store can forget a person |
| Orchestrate one payment; choreograph renewals | Strict order, deadlines and a waiting caller need one owner. Independent reactions to one fact do not |
| gRPC for antifraud, HTTP elsewhere | The fraud check is the only hot internal hop with a tight deadline |
| Kafka, 12 partitions, key = aggregate id | Events of one payment stay ordered. 12 partitions cap consumer replicas at 12 |
| Money as `int64` minor units plus currency | No floats. The currency's exponent comes from a table. Rounding rules are explicit |
| Two replicas of every service from day one | Proves that workers, schedulers and consumers are safe with N replicas |
| One module, one binary per service | Shared code lives in `internal/platform`; services never import each other's code, only event contracts and generated clients |

## Measured

Everything below ran on one laptop (8 threads, 23 GiB RAM). The whole stack ran in Docker Compose,
with 2 replicas of each service and one Postgres and one Kafka for all of them. k6 drove it at a
fixed arrival rate. bank-sim answers in 150 ms and declines 8 % / 3 % of cards on two banks, so
failover runs throughout.

### Load

| Run | Result |
|---|---|
| **Steady, 200 RPS for 10 min** | p99 311 ms (target 4 s); 0 errors in 120 000 requests; antifraud `Check` p99 3.7 ms (target 50 ms); Kafka → ledger lag p99 24 ms; 0 double charges, ledger balanced |
| **Ramp, 50 → 600 RPS** | 0 failed requests of 291 881. **The knee is about 440 RPS:** antifraud `Check` p99 passes 50 ms, payments' connection pool starts queueing, and p99 jumps from 0.5 s to 2.2 s, still under the 4 s target. The limit is the single Postgres, at about 2 CPU cores for every service together |
| **Soak, 150 RPS** | Stopped at 24 of 60 min: 214 536 payments, no errors. Goroutines and memory return to baseline after the load |

Projections were rebuilt from the event store at full traffic: 39 256 streams in 7.7 s, 0
differences.

### Chaos

At 100 RPS, with toxiproxy in front of the banks. After every experiment `cmd/invariants` checks
that there is no double charge, the ledger balances and nothing is stuck. It was clean every time.

| Fault | What happened |
|---|---|
| One bank fails fast | Breaker open in 1.0–3.7 s; approval 99.0 % (steady state 99.1 %) |
| One bank slow (2.5 s) | The bulkhead sends the overflow to the next bank; p99 3.0 s, 0 % over 4 s |
| One bank never answers | Breaker opens; approval 98.6 %, p99 0.46 s |
| Postgres down 30 s | `/readyz` 503, requests fail in 5 ms instead of hanging, recovery without restarts |
| Kafka down 30 s | No effect on payments; the outbox backlog drained after restart |
| antifraud or Redis down | The merchant's fail policy applies at once; p99 unchanged |
| A payments replica killed | The other replica serves; recovery finishes the killed replica's attempts |

### Kubernetes

On a single-node k3d cluster with 2 replicas of each service, k6 sent 200 RPS through the ingress.
`invariants` was clean after every run.

| Experiment | Result |
|---|---|
| Rolling restart of payments, antifraud, ledger | **0 failed** of 71 970. Without the preStop sleep: 204 failed |
| Postgres primary pod deleted | Replica promoted in 7–23 s; requests failed only during the switch (about 16 s). This took two fixes: a 5 s smart-shutdown window instead of CloudNativePG's 180 s, and a 3 s connect timeout. Without the timeout, a dial to the deleted primary hung for about 2 minutes |
| Vault's card key rotated under traffic | 12 043 cards re-encrypted; **0 failed** |

### Autoscaling

The stage 11 ramp (50 → 600 RPS) ran on the cluster twice: with fixed replicas, and with HPA
(payments, antifraud, vault on CPU) plus KEDA (ledger, billing, webhooks on Kafka lag). PgBouncer
sat in front of Postgres both times.

| | Fixed replicas | Autoscaling |
|---|---|---|
| First target missed at | ~210 RPS | ~210 RPS |
| Failed requests over the ramp | 21.5 % | 16.3 % |
| Back at minimum replicas after the load | — | 7 min |

**Autoscaling did not move the knee.** The limit was PgBouncer's 12 server connections for the
payments database: all were busy and 17 clients waited. Adding payments pods only added clients
to that queue. Postgres itself used 1.4 cores.

**KEDA after a stall.** The ledger was held at 0 replicas for 2 minutes under 200 RPS, falling
23 314 records behind. KEDA scaled it to 4 replicas, and it caught up in 31 s with every posting
booked once.

### Hypotheses

Each feature that claims a business effect was stated as a hypothesis first. Results are written
down when they fail too.

| | Hypothesis | Result |
|---|---|---|
| H1 | Failover on soft declines raises approval by 5+ points | **Confirmed in the simulator:** +7.0 pp. That is what the bank profiles allow, so it proves the mechanism, not real acquirers |
| H3 | A distinct-cards velocity rule blocks 90 % of card testing with under 0.5 % false positives | **Rejected:** recall 80 %, false positives 5.4 %. A per-device limit lets the first N cards of every burst through. A per-IP limit declines everyone behind a shared office IP |
| H6 | Snapshots do not pay off at payment stream lengths | **Confirmed:** a write reads 6 events at p99; a snapshot only wins above about 30. Snapshots stay off |
| H7 | Bank breakers keep approval and p99 through a one-bank outage | **Confirmed only for a bank that does not answer:** approval 72.4 % → 98.6 %, p99 3.96 s → 0.46 s. Failover already handles fast failures, and the bulkhead handles slow banks |
| H8 | Rolling updates lose no requests with readiness, preStop and a graceful drain | **Confirmed:** 0 failed with the 5 s preStop; 204 failed without it |
| H9 | Autoscaling moves the knee until Postgres's CPU limits it | **Rejected:** the knee stayed at ~210 RPS. The limit was the pooler's server connections, not Postgres's CPU |
| H2, H4, H5 | Retry timing by decline reason; shadow mode for new rules; 3DS only on risky payments | Mechanisms and dashboard panels are built; not evaluated yet |

## Run locally

Requirements: Go 1.27, Docker with Compose, golangci-lint v2.

```bash
make up                 # the whole stack
make demo               # plus live traffic: legit customers and fraud scenarios
make smoke              # end-to-end check of every flow (~7 min), then tears the stack down
make lint test          # golangci-lint, unit tests with -race
make test-integration   # on real Postgres, Kafka and Redis (testcontainers)
make load SCENARIO=steady|ramp|soak
make chaos-up && make chaos EXP=bank-down   # or all experiments
make invariants         # double charges, ledger balance, stuck work
make down
```

| What | URL |
|---|---|
| Console | http://localhost:18080 |
| payments API (2 replicas) | http://localhost:18081, http://localhost:18082 |
| Grafana | http://localhost:13000 |
| Prometheus | http://localhost:19090 |
| Jaeger | http://localhost:16686 |
| kafka-ui | http://localhost:18090 |

## Run on Kubernetes

The same images run on a local single-node k3d cluster. Requirements: Docker, and k3d, helm,
kubectl, kubeconform at the pinned versions: `make k8s-tools` installs them into `~/.local/bin`,
each checked against its release's sha256.

```bash
make k8s-up                      # cluster, operators, Postgres, Kafka, monitoring, services (~5 min from zero)
make k8s-smoke                   # payment, refund, renewal, erasure, antifraud fail policy, invariants
make k8s-experiment EXP=rollout  # or pg-failover, rekey; under 200 RPS of k6
make k8s-load SCENARIO=ramp      # k6 on the cluster, then a table per minute: RPS, p99s, replicas, Postgres CPU
make k8s-lint                    # helm lint + kubeconform
make k8s-down
```

**What runs where:**
- **Postgres: CloudNativePG**, a primary and a streaming replica.
  - Every service has its own role, and `pg_hba` lets that role reach only its own database, over
    TLS only.
  - In compose this isolation was a code rule; here the database enforces it.
- **Kafka: Strimzi** in KRaft mode. Topics and DLQs are `KafkaTopic` resources.
- **Services: one Helm chart.** Every service is an entry in `values.yaml`.
  - Each pod runs as non-root on a read-only root filesystem, without a service account token.
  - Probes: `/healthz` for startup and liveness, `/readyz` for readiness.
  - Rollouts: `maxUnavailable: 0`. A 5 s `preStop` lets Traefik and kube-proxy drop the pod
    before SIGTERM starts the 25 s drain.
- **Autoscaling:**
  - HPA on CPU for payments, antifraud and vault; KEDA on Kafka consumer lag for ledger, billing
    and webhooks.
  - Services reach Postgres through PgBouncer in transaction mode; migrations connect directly.
  - `helm template` fails if every service at its maximum replicas would open more connections
    than PgBouncer or Postgres accepts.
- **Migrations run as Helm pre-upgrade Jobs.** A failed migration stops the release before any
  pod changes.
- **Keys** are generated into Kubernetes Secrets on the first install and never written to disk.
  `vault rekey` rotates the card master key under traffic: `scripts/k8s-rekey.sh`.

| What | URL |
|---|---|
| Console | http://console.localhost:18000 |
| payments API | http://api.localhost:18000 |
| Grafana | http://grafana.localhost:18000 |
| Prometheus | http://prometheus.localhost:18000 |

## CI

Every pull request and every push to `main` runs `.github/workflows/ci.yml`:
- **lint** (golangci-lint, `make k8s-lint`), **test** (`-race`), **integration** (testcontainers),
  **proto** (generated code current, no breaking change against `main`);
- then, in parallel:
  - **smoke:** the compose stack and every flow;
  - **e2e:** a fresh k3d cluster in the runner, `K8S_PROFILE=ci make k8s-up`, then
    `make k8s-smoke`. The CI profile fits the runner's 4 vCPUs: no monitoring stack, one Postgres
    instance, smaller requests; operators, PgBouncer, KEDA, two replicas and the migration hooks
    stay. A failed run uploads the cluster's state (pods, events, logs) as an artifact.
- **publish,** on `main` and `v*` tags only, after both: the images e2e ran are pushed to
  `ghcr.io/gandalff2k/payflow-<service>`, tagged `sha-<7>`, `main`, and on a tag the version and
  `latest`. A pull request never touches GHCR.

The published images on the cluster, instead of local builds:

```bash
helm upgrade --install payflow deploy/helm/payflow -n payflow \
  --set image.registry=ghcr.io/gandalff2k --set image.namePrefix=payflow- --set image.tag=sha-<7>
```
