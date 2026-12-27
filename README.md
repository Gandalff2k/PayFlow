# PayFlow

[![ci](https://github.com/Gandalff2k/PayFlow/actions/workflows/ci.yml/badge.svg)](https://github.com/Gandalff2k/PayFlow/actions/workflows/ci.yml)

A small payment orchestration platform in Go. It takes one-time payments and subscriptions, sends
them to several acquiring banks with failover between them, keeps cards in a vault, checks fraud in
real time, books every movement in a double-entry ledger and handles disputes, settlement and
payouts to merchants.

It is built around the failures that actually hurt in payments: a bank that times out so nobody
knows if the card was charged, an event lost between the database and Kafka, the same request sent
twice, a replica killed in the middle of a charge. Each of them is reproduced by a test or an
experiment, and the numbers below come from those runs.

It runs on Kubernetes and installs itself from git: Terraform makes the machine, Ansible turns it into
a k3s node and Argo CD does the rest. From nothing in AWS to a passed end-to-end test took 6.5 minutes
([how](#deploy)).

Banks, merchants and customers are simulated, so only test card numbers ever get into the system.

![PayFlow architecture](assets/architecture.drawio.svg)

## Services

| Service | What it does | Storage |
|---|---|---|
| payments | Runs one payment step by step: idempotency, vault, antifraud, bank choice, charge, failover, timeout inquiry, refunds, customer erasure | Postgres, event-sourced |
| vault | Encrypts cards, issues tokens, detokenizes for payments only | Postgres (AES-GCM, rotatable keys) |
| antifraud | Approve, decline or 3DS within 50 ms. Rules are data with versions and a shadow mode; it also keeps a score, velocity counters and a graph of devices and cards | Postgres, Redis |
| billing | Subscriptions, renewals, retries on a fixed schedule or by the reason of the decline | Postgres |
| ledger | Double-entry journal; merchant balances pending, available, reserved and in transit | Postgres, append-only |
| webhooks | Signed delivery to merchants with retries | Postgres |
| disputes | Chargeback saga from the notice to the outcome, with deadlines and compensation | Postgres |
| settlement | Reconciles bank files with the ledger line by line and pays merchants out | Postgres |
| bank-sim, merchant-sim, trafficgen, console | Fake banks (chargebacks, settlement files, a 3DS server), a fake merchant, legit and fraud traffic, a plain HTML console | — |

Every service owns its database and none reads another's tables. Data crosses boundaries only
through APIs and Kafka events, and a service imports only the event contracts and generated
clients, never another service's code.

## How a payment works

![On a decline the payment moves to another bank; on a timeout PayFlow asks the bank what happened instead of charging again](assets/payment-flow.svg)

The merchant calls `POST /v1/payments` with an `Idempotency-Key`. The key is written to Postgres
and committed before anything else happens, so the same key with the same body gets the stored
response back, a different body gets 422 and a request that is still running gets 409. It is
committed before the fraud check on purpose: otherwise a retried request would be counted by the
velocity rules a second time and start to look like fraud.

Then the card token is detokenized through vault (200 ms deadline) and antifraud `Check` runs over
gRPC (50 ms). If antifraud is down the merchant's policy decides whether to let the payment through
or decline it, because for one shop a lost sale costs more than fraud and for another it is the
other way round. antifraud can ask for 3DS, and the result is read from the issuer's ACS, never from
the customer's browser.

The bank comes from the route for the currency, skipping a bank whose circuit breaker is open or
whose bulkhead (charges in flight to that bank from this replica) is full. Each attempt has its own
id, which is also its idempotency key at the bank. Then, depending on the answer:
- a soft decline that another bank may not give fails over to the next bank, within a 5 s budget;
- `insufficient_funds` and hard declines end the payment, since another bank sees the same empty
  account or stolen card;
- a timeout never fails over. The bank may or may not have charged the card, so a second bank could
  charge it twice. The payment stays `processing` and scheduled inquiries ask the bank what
  happened. After the last inconclusive one the attempt is reversed, and the reversal leaves a
  tombstone at the bank so the original request, if it arrives late, charges nothing.

Every state change is one transaction: domain events go to the event store and integration events
to the outbox in the same commit.

Renewals are choreographed: billing says a renewal is due, payments charges it, ledger books it and
webhooks tells the merchant, each reacting to the event on its own. Disputes are an orchestrated
saga instead, because there are deadlines and compensations to keep track of: the funds are frozen,
the merchant is asked, the response is submitted, then the funds are released or debited, and each
step is a row written before its call. In settlement a capture first lands in the merchant's
pending balance and only a matching line in the bank's file makes it available, so the platform
never pays out money the bank has not paid yet.

## Design decisions

| Decision | Why |
|---|---|
| Transactional outbox, inbox dedup on consumers | The state and its event commit together, so nothing is lost or doubled between Postgres and Kafka. Relays run in every replica and claim rows with `FOR UPDATE SKIP LOCKED`, and a row waits while an older one with the same key is unpublished, so each aggregate's events still go out in order |
| Event sourcing only in payments | "What happened, in what order" is the question in disputes and double-charge investigations, and a payment has only 5–15 events. Elsewhere it would just make queries and migrations harder, so other services use plain tables |
| Schema version per event type, upcasters | Old events are lifted to the current version when read, so the store is never migrated |
| Crypto-shredding for customer data | An append-only store can't delete a person, so customer data is sealed with a key per customer and erasure deletes the key |
| Orchestrate one payment, choreograph renewals | Strict order, deadlines and a caller who is waiting need one owner; independent reactions to one fact don't |
| gRPC for antifraud, HTTP elsewhere | The fraud check is the only hot internal call with a tight deadline; the rest is easier to debug as HTTP |
| Kafka, 12 partitions, key = aggregate id | One payment's events stay in one partition and in order. It also caps consumer replicas at 12 |
| Money as `int64` minor units plus currency | No floats. The exponent comes from a table per currency, and fees round half to even so the platform doesn't win half a cent on every tie |
| Two replicas of every service from day one | It is the only way to show workers, schedulers and consumers are safe with more than one copy |
| One trace per payment, through Kafka too | The outbox row carries the writer's `traceparent`, so the consumer's span is a child of the request that caused the event and the ledger posting shows up inside the payment's trace in Jaeger. Postgres queries and outgoing calls are traced only inside a trace, otherwise polling loops would bury the requests; the recovery and 3DS sweeps are not traced. Logs carry `trace_id` next to `correlation_id` |
| One module, one binary per service | Shared code lives in `internal/platform`, and a change to an event contract changes all its consumers in the same commit |

## Measured

Everything below ran on one laptop with 8 threads and 24 GiB RAM. The whole stack was in Docker
Compose with 2 replicas of each service, and one Postgres and one Kafka shared by all of them. k6
sent requests at a fixed arrival rate. bank-sim answers in 150 ms and declines 8% and 3% of cards on
two of the banks, so failover is working the whole time.

### Load

| Run | Result |
|---|---|
| Steady, 200 RPS for 10 min | p99 311 ms (target 4 s), 0 errors in 120 000 requests, antifraud `Check` p99 3.7 ms (target 50 ms), Kafka to ledger lag p99 24 ms, no double charges, ledger balanced |
| Ramp, 50 → 600 RPS | 0 failed out of 291 881, knee at about 440 RPS |
| Soak, 150 RPS | Stopped with 214 536 payments and no errors; goroutines and memory back to baseline after the load |

At the knee antifraud `Check` p99 went past 50 ms and the payments connection pool started queueing,
so p99 jumped from 0.5 s to 2.2 s, still under the 4 s target. The limit was the single Postgres at
about 2 CPU cores for every service together. The projections were also rebuilt from the event store
at full traffic: 39 256 streams in 7.7 s with 0 differences.

Tracing was measured with the same steady run twice on a fresh stack, every trace sampled. Latency
barely moved: p99 went from 316 to 323 ms and antifraud `Check` p99 from 7 to 10 ms, with 0 errors
both times. CPU is where it costs: payments went from 0.42 to 0.58 cores and all services together
from 1.05 to 1.40, about a third more, and Jaeger held 5 GiB of traces in memory after 10 minutes.
So sampling everything is fine on a laptop, while a real load would sample a share of traces.

### Chaos

At 100 RPS, with toxiproxy in front of the banks. After every experiment `cmd/invariants` checked
that nothing was charged twice, the ledger balanced and nothing got stuck, and it was clean every
time.

| Fault | What happened |
|---|---|
| One bank fails fast | Breaker open in 1.0–3.7 s, approval 99.0% (99.1% normally) |
| One bank slow (2.5 s) | The bulkhead sends the overflow to the next bank; p99 3.0 s, nothing over 4 s |
| One bank never answers | Breaker opens; approval 98.6%, p99 0.46 s |
| Postgres down 30 s | `/readyz` 503, requests fail in 5 ms instead of hanging, recovery without restarts |
| Kafka down 30 s | No effect on payments; the outbox backlog drained after the restart |
| antifraud or Redis down | The merchant's fail policy applies right away; p99 unchanged |
| A payments replica killed | The other replica serves, and recovery finishes the killed one's attempts |

### Kubernetes

On a single-node k3d cluster with 2 replicas of each service, k6 sent 200 RPS through the ingress,
and `invariants` was clean after every run.

A rolling restart of payments, antifraud and ledger failed 0 out of 71 970 requests. Without the
preStop sleep 204 failed, because the pod stopped taking requests before Traefik and kube-proxy had
dropped it.

Deleting the Postgres primary first took 198 s to promote the replica, since CloudNativePG gives
the primary 180 s to shut down. With that cut to 5 s the pods still stayed unready for about 2
minutes: dials went to the deleted primary's address and the kernel kept retrying the SYN. A 3 s
connect timeout fixed that, and now the replica is promoted in 7–23 s and requests fail only during
the switch, about 16 s.

Rotating vault's card key under traffic re-encrypted 12 043 cards with 0 failed requests.

### Autoscaling

The same 50 → 600 RPS ramp ran on the cluster twice: with fixed replicas, and with HPA (payments,
antifraud and vault on CPU) plus KEDA (ledger, billing and webhooks on Kafka lag). PgBouncer sat in
front of Postgres both times.

| | Fixed replicas | Autoscaling | Autoscaling, pooler ×2 |
|---|---|---|---|
| First target missed at | ~210 RPS | ~210 RPS | ~210 RPS |
| Highest answered rate | 329 RPS | 313 RPS | 389 RPS |
| Failed requests over the ramp | 21.5% | 16.3% | 2.9% |
| Back at minimum replicas after the load | — | 7 min | not recorded |

Autoscaling did not move the knee. The limit was PgBouncer's 12 server connections for the payments
database: all of them were busy and 17 clients waited, so more payments pods only added clients to
that queue while Postgres itself used 1.4 cores.

The third run doubled the pooler's server connections (`default_pool_size` 6 → 12, 24 for
payments). The top got much better: p99 stayed around 1.3–1.5 s up to 317 RPS and failures fell
from 16.3% to 2.9%. The knee didn't move though: at 210 RPS antifraud `Check` p99 was 72 ms and
payments p99 1.3 s, same as before, with Postgres at 1 core. I didn't record the node's CPU, so
the next limit is a guess: the one laptop node, shared with another stack. This run also had
tracing on, which the first two didn't, and that costs about a third more CPU.

KEDA did help after a stall. The ledger was held at 0 replicas for 2 minutes under 200 RPS and fell
23 314 records behind; KEDA scaled it to 4 replicas and it caught up in 31 s, with every posting
booked once.

The 440 RPS in compose and 210 on the cluster are not a regression, they hit different limits: the
Postgres CPU in compose, the pooler's connections on the cluster (and with more connections,
something not measured yet).

### What I expected and what happened

Before building a feature that claims a business effect I wrote down what it should change and by
how much. The results are kept also when it didn't hold.

| Expected | What happened |
|---|---|
| Failover on soft declines raises approval by 5+ points | 82.5% → 89.6% on the same traffic. That is what the bank-sim profiles allow, so it shows the mechanism works, not what real acquirers would give |
| A distinct-cards velocity rule blocks 90% of card testing with under 0.5% false positives | It didn't: 80% blocked, 5.4% false positives. A limit per device lets the first few cards of every burst through, and a limit per IP declines a whole office behind one address |
| Snapshots don't pay off at payment stream lengths | Right: a write reads 6 events at p99, and a snapshot only wins at around 30. Snapshots stay off |
| Bank breakers keep approval and p99 through one bank's outage | Only for a bank that doesn't answer: approval 72.4% → 98.6%, p99 3.96 s → 0.46 s. Fast failures are already handled by failover, slow banks by the bulkhead |
| Rolling updates lose no requests with readiness, preStop and a graceful drain | 0 failed with the 5 s preStop, 204 without it |
| Autoscaling moves the knee until Postgres CPU limits it | It didn't: the knee stayed at ~210 RPS because the pooler's connections ran out first |
| Retrying renewals by decline reason recovers 10%+ more revenue than a fixed schedule (1, 3 and 5 days after each decline) | It didn't: 78.0% recovered vs 78.7%. It got there with 35% fewer retries (1.46 per recovered renewal vs 2.26) and faster (12 s vs 17 s median on the compressed clock). On this simulator the fixed schedule reaches the payday too, just later |
| Shadow mode shows a rule's false positives before it is switched on | Mostly. For velocity rules shadow matched what happened after activation (device limit 2: 0% in both). For a rule that counts declines shadow underestimated it, 2.5% vs 3.8%, cause once active its own declines feed the counter. Either way shadow already showed it was over the 0.5% budget |
| 3DS only on risky payments keeps conversion within reach of no 3DS and fraud under 0.1% of volume | Yes on this traffic: 93.2% conversion vs 84.6% with 3DS on everything and 94.6% without; fraud through was 0.07% of volume vs 3.3% without 3DS. The risk score was written knowing that the simulated fraudsters spend more and use several cards per device, so the split is cleaner than real fraud would give |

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

The same images run on a local single-node k3d cluster. It needs Docker plus pinned versions of
k3d, helm, kubectl and a few checkers; `make k8s-tools` installs them into `~/.local/bin` and checks
each against its release's sha256.

```bash
make k8s-up                      # cluster, operators, Postgres, Kafka, monitoring, services (~5 min from zero)
make k8s-smoke                   # payment, refund, renewal, erasure, antifraud fail policy, invariants
make k8s-experiment EXP=rollout  # or pg-failover, rekey; under 200 RPS of k6
make k8s-load SCENARIO=ramp      # k6 on the cluster, then a table per minute: RPS, p99s, replicas, Postgres CPU
make k8s-lint                    # helm lint + kubeconform
make k8s-down
```

Postgres runs on CloudNativePG as a primary and a streaming replica. Every service has its own role
and `pg_hba` lets it reach only its own database and only over TLS, so the isolation that was a code
rule in compose is enforced by the database here. Kafka runs on Strimzi in KRaft mode, with topics
and DLQs as `KafkaTopic` resources.

The services are one Helm chart where each service is an entry in `values.yaml`. Pods run as non-root
on a read-only root filesystem and without a service account token. `/healthz` is the startup and
liveness probe and `/readyz` the readiness one. Rollouts use `maxUnavailable: 0`, and a 5 s
`preStop` lets Traefik and kube-proxy drop the pod before SIGTERM starts the 25 s drain.

HPA scales payments, antifraud and vault on CPU, and KEDA scales ledger, billing and webhooks on
Kafka consumer lag. Services reach Postgres through PgBouncer in transaction mode, while migrations
connect directly because goose holds a session lock. `helm template` fails if every service at its
maximum replicas would open more connections than PgBouncer or Postgres accepts. Migrations run as
Helm pre-upgrade Jobs, so a failed one stops the release before any pod changes. Keys are generated
into Kubernetes Secrets on the first install and never written to disk, and `vault rekey` rotates
the card master key under traffic (`scripts/k8s-rekey.sh`).

| What | URL |
|---|---|
| Console | http://console.localhost:18000 |
| payments API | http://api.localhost:18000 |
| Grafana | http://grafana.localhost:18000 |
| Prometheus | http://prometheus.localhost:18000 |
| Jaeger | http://jaeger.localhost:18000 |

## Deploy

`make k8s-up` installs what is on the laptop. The other path installs what is in git: Argo CD runs in
the cluster, compares it with the repository and fixes the difference, so nobody runs `helm upgrade`
and CI needs no access to the cluster.

```bash
make gitops-up    # an empty k3d cluster, everything on it installed by Argo CD
make vm-up        # the same on a local VM: Terraform makes it, Ansible installs k3s and Argo CD
make vm-tunnel    # its ingress on http://console.localhost:18000
make vm-down      # deletes the VM and its disks
make cloud-up     # the same on an EC2 server in AWS, billed until make cloud-down
make cloud-down   # deletes it and checks that nothing is left
```

After a green run on `main` CI publishes the images and writes one commit to the `deploy` branch: the
whole tree of that `main` commit plus the new image tag. Argo CD follows that branch. Charts and tag
move together, so a rollback is one `git revert` there and `main` gets no bot commits. The schema does
not go back, cause migrations only go forward, so each one has to work with the previous release too.

One root Application creates the others in waves: operators, then Secrets, then Postgres and Kafka,
then the services. The order matters because the migrations would otherwise start before the database
exists, and Argo CD only waits for a child Application if it is given a health check for that kind,
which it doesn't have by default.

Secrets are in git too, encrypted with Sealed Secrets. The key is made once and kept outside the
repository instead of letting each cluster make its own, otherwise a new cluster could not read what
is already in git. That also means `gitops-up` and `vm-up` work only with my key and a token for the
private images. A fork would point `repoURL` at itself, delete `deploy/gitops/secrets` and run `make
gitops-seal`; `make k8s-up` needs none of that.

Terraform makes the machine and nothing inside it, Ansible turns it into a k3s node with Argo CD, and
Argo CD owns everything in the cluster. The local VM is Ubuntu on libvirt with 4 vCPU and 8 GB. Only SSH by
key is used to reach it, and a second `make vm-up` reports `changed=0`.

| Measured, on the laptop unless it says AWS | Result |
|---|---|
| Empty k3d → everything healthy | 298 and 337 s, 248 s with the CI profile |
| No VM → green smoke | 402 s: Terraform 20, Ansible 52, Argo CD 252, the smoke test 78 |
| Nothing in AWS → green smoke | 393 s: Terraform 55 with my `yes`, Ansible 52, Argo CD 203, the smoke test 83 |
| Push to `main` → all 12 services replaced | about 16 min of CI, then 144 and 218 s |
| `git revert` → previous images running | 132, 150 and 181 s, of which replacing the pods is about 22 s |
| Image changed or Service deleted by hand | back in 0.2–1.1 s; repeated changes wait longer, since Argo CD backs off |

The two installs download every image on the way, so they are as fast as the registry: on another
run KEDA alone took over six minutes because its images came slowly. Most of the wait after a push
is Argo CD polling git every 2–3 minutes, as GitHub can't reach a laptop with a webhook.

Two things only showed up here. One service of twelve rolled out 74 s later than the rest: after a
small `COPY` PgBouncer keeps the server connection busy until the client disconnects, so settlement
had taken its whole pool and its new pod couldn't connect. It now closes the connection it used, and a
test through PgBouncer covers it. And on the VM Postgres crashed in a loop while k3d was fine:
containerd's AppArmor profile blocked signals between processes of one container on Ubuntu 26.04. k3d
runs its node unconfined and never hit it; k3s 1.36.8 has the fix.

### On AWS

`make cloud-up` does the same in an AWS account with nothing prepared in it. Terraform creates ten
resources: a VPC with one public subnet, an internet gateway and a route, a security group, an SSH key
and one `c6a.xlarge` in Frankfurt with a 40 GB disk. It shows the plan and waits for a `yes`, cause
from there it costs money. After that nothing is specific to AWS. The local VM and the cloud one share
the same script, Ansible roles and `deploy` branch, so what I had tested for free is what ran there.

![The EC2 server while PayFlow ran on it](assets/aws-ec2.png)

I ran it once, on 2026-12-23, with the CI profile: one Postgres instance and no monitoring stack, so
that it fits 8 GB. After 393 s all 12 services, Postgres, Kafka and Argo CD were running on that
server, and the smoke test had passed: a payment, a refund, a stolen card, a subscription renewal and
antifraud going down and coming back, then the checks that no payment was taken twice and the ledger
sums to zero. It used about half of the memory.

![Argo CD on the EC2 server: every application healthy and in sync](assets/argocd-aws.png)

The API trusts the merchant header, so it must not be reachable from the internet. The security group
lets in SSH from my address only, and the console, Argo CD and the Kubernetes API go through an SSH
tunnel. From outside, of the six ports I tried only 22 answered. The server has no IAM role, so there
are no AWS credentials on it to steal, and the metadata service takes only IMDSv2 with one hop, which
is there to keep pods away from it. The access key Terraform used has rights to EC2 and not to billing
or users.

The server lived for 14.5 minutes, about $0.05 at list price. Left on by accident it would be around
$140 a month, so `make cloud-down` doesn't trust `terraform destroy` alone. It asks AWS for servers,
disks, addresses, keys and networks with the project's tag and fails if there are any.

Two things were different from the local VM:

- An EC2 server doesn't have its public address on its own network interface. The tunnel used to
  forward to the address SSH connects to, which would not work here, so now it asks the node for its own.
- The check for leftovers first looked for tags, and right after the first `cloud-down` it reported a
  disk that no longer existed. AWS goes on listing the tags of deleted things for a while, so the check
  asks for the resources themselves.

It is one server with k3s and not EKS. EKS would take the control plane off my hands, but it is billed
by the hour on its own and would replace the Ansible part instead of reusing it. For real traffic I
would want several nodes in different zones and a managed database, cause here one lost server takes
everything with it.

## CI

Every pull request and push to `main` runs `.github/workflows/ci.yml`. First lint (golangci-lint,
the charts, Terraform and Ansible), unit tests with `-race`, integration tests on testcontainers,
and a proto check that the generated code is current and nothing breaks against `main`. Then two
jobs in parallel:
- smoke brings up the compose stack and goes through every flow;
- e2e creates a fresh k3d cluster in the runner with `K8S_PROFILE=ci make k8s-up`, then runs
  `make k8s-smoke`. The CI profile fits the runner's 2 vCPUs with no monitoring stack or Jaeger, one
  Postgres instance and smaller requests, but keeps the operators, PgBouncer, KEDA, two replicas
  and the migration hooks. A failed run uploads the cluster's state (pods, events, logs) as an
  artifact.

On a push to `main` the images e2e tested are then published as they are, not rebuilt, and the
`deploy` branch moves to that commit.

## What a real service would add

The banks are simulated, so approval numbers show that the mechanisms work, not what real acquirers
would do. Beyond that a production version would:
- give payments its own Postgres and find what holds the cluster at 210 RPS once the pooler has
  enough connections;
- learn paydays per customer instead of one calendar, and evaluate risk scores on real chargebacks
  instead of the traffic generator's labels;
- add email reminders for failed renewals, an account updater and network tokens;
- handle currency conversion;
- keep card keys in a real HSM and go through PCI scope for vault;
- clean up old outbox, inbox and idempotency rows.
