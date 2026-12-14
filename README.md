# TicketMEI — Distributed Event Ticketing Microservices Platform

**Authors:** Guilherme Basílio (2100123), Carlos Santos (2128623) & Santiago Pires (2112323)

**Institution:** University of Madeira

**Course:** Distributed Systems — MSc in Informatics Engineering (2026/2027)

**Date:** December 2026

An end-to-end cloud-native distributed event ticketing platform designed and implemented using a **microservices architecture** orchestrated on **Kubernetes (`k8s`)**, incorporating fault-tolerance mechanisms (**Redis-backed Rate Limiting**, **Circuit Breaker with Exponential Backoff & Jitter**), distributed transaction management (**Orchestrated Saga Pattern** with compensating transactions), strong consistency via **Raft Consensus** ($3$-node replicated state machine), full **GitOps CI/CD** (**GitHub Actions + GHCR + ArgoCD**), and real-time observability (**Prometheus + Grafana + k6**).

## System Architecture & Engineering Scope

### 1. Microservices Topology & Communication Paradigms

All external client traffic enters exclusively through the **API Gateway**, isolating internal domain services within the cluster network. Each microservice maintains strict data ownership (database-per-service / isolated state):

* **API Gateway (`api-gateway/` — Port `8000`):** Single ingress entry point routing external synchronous HTTP requests (`GET /events`, `GET /events/{id}`, `POST /orders`, `GET /orders/{id}`) and enforcing distributed **Redis** per-IP rate limiting (`HTTP 429 Too Many Requests`).

* **Catalog Service (`catalog/` — Port `8001`):** Read-heavy microservice serving static event metadata, venue details, and base pricing backed by `data/events.json`.

* **Order Service (`order/` — Port `8002`):** Core checkout orchestrator managing order lifecycle states (`PENDING` $\rightarrow$ `CONFIRMED` / `FAILED` / `CANCELLED`), coordinating synchronous **Saga** steps across `Inventory` and `Payment`, encapsulating payment calls in a **Circuit Breaker**, and publishing asynchronous `OrderCreated` domain events.

* **Notification Service (`notification/` — Port `8003`):** Asynchronous AMQP consumer subscribed to **RabbitMQ** (`orders.exchange`), simulating confirmation e-mail dispatch ($100\text{ ms}$ processing latency) and persisting delivery audit logs.

* **Payment Service (`payment/` — Port `8004`):** Simulated payment gateway supporting runtime fault injection (`POST /payments/configure-faults`) for deterministic testing of error rates ($p_{\text{err}} \in [0, 1]$) and artificial network latency ($\Delta t$).

* **Inventory Service (`inventory/` — HTTP Port `8005`, Raft RPC Port `9005`):** Strongly consistent ticket stock engine backed by a $3$**-node Raft consensus cluster** (`raft.js`) replicating state transitions (`RESERVE` / `RELEASE` / `SET_STOCK`) across leader and follower nodes without a centralized relational bottleneck.

### 2. Resilience, Consistency & Distributed Transactions

* **Distributed Rate Limiter (Part I — Phase 3):** Redis-backed per-client IP rate limiting protecting critical checkout endpoints (`POST /orders`), immediately rejecting burst excess traffic with `HTTP 429`.

* **Circuit Breaker & Retry with Jitter (Part II — Phase 1):** Wraps synchronous `Order` $\rightarrow$ `Payment` calls with configurable failure threshold (`CB_FAILURE_THRESHOLD=5`), request timeout (`PAYMENT_TIMEOUT_MS=2000`), and exponential backoff with randomized jitter (`PAYMENT_MAX_RETRIES=2`, `PAYMENT_RETRY_BASE_MS=100`). Transitions autonomously across `CLOSED` ($0$), `OPEN` ($1$, fail-fast returning `HTTP 503`), and `HALF-OPEN` ($2$, single probe request after `CB_RESET_TIMEOUT_MS=10000`) states.

* **Orchestrated Saga Pattern (Part II — Phase 2):** Coordinates multi-service atomic checkouts:

  1. *Step 1 (Reserve):* Synchronous reservation via `POST /inventory/reserve`.

  2. *Step 2 (Charge):* Synchronous payment processing via `POST /payments` (protected by Circuit Breaker).

  3. *Step 3 (Confirm / Compensate):* Transitions order to `CONFIRMED` and emits `OrderCreated` to RabbitMQ on success (`HTTP 201`); triggers compensating transaction `POST /inventory/release` (up to $3$ retries with jitter) to restore stock if payment fails (`HTTP 502` / `HTTP 503`).

* **Raft Consensus Cluster (Part II — Phase 3):** $3$-replica cluster (`inventory-0`, `inventory-1`, `inventory-2`) implementing leader election (`RequestVote` RPC with randomized $300\text{--}600\text{ ms}$ election timeouts), log replication (`AppendEntries` RPC with $100\text{ ms}$ heartbeats and majority quorum commits), and automatic follower-to-leader HTTP write proxying to guarantee zero overbooking under node failures.

### 3. Observability & GitOps CI/CD Pipeline

* **Prometheus & Grafana (`prometheus/`, `dashboard1.json`, `dashboard-global.json`):** Every microservice exposes a `/metrics` endpoint tracking RED metrics (Rate, Errors, Duration histograms), RabbitMQ queue depth, Circuit Breaker states, Saga outcomes, and Raft leadership/commit indices.

* **Automated Delivery (`argocd/`, `k8s-local/`, `k8s-global/`):** GitHub Actions pipelines perform path-filtered builds, push immutable SHA-tagged images to **GHCR**, and update Kubernetes manifests monitored by **ArgoCD** for zero-touch reconciliation across local (`Docker Desktop / k3s`) and global clusters.

## Key Service Endpoints & Telemetry Metrics

| Service | Primary Endpoints | Prometheus Metrics Exposed (`/metrics`) | 
| ----- | ----- | ----- | 
| **API Gateway** | `GET /events`, `GET /events/{id}`, `POST /orders`, `GET /orders/{id}`, `GET /health`, `GET /metrics` | `gateway_requests_total` (Counter: `method`, `endpoint`, `http_status`), `gateway_request_duration_seconds` (Histogram: `endpoint`), `gateway_rate_limit_exceeded_total` (Counter: `endpoint`) | 
| **Catalog** | `GET /events`, `GET /events/{id}`, `GET /health`, `GET /metrics` | `catalog_requests_total` (Counter: `endpoint`, `http_status`), `catalog_request_duration_seconds` (Histogram: `endpoint`) | 
| **Order** | `POST /orders`, `GET /orders/{id}`, `GET /metrics` | `orders_initiated_total` (Counter: `status`), `circuit_breaker_state` (Gauge: `0=Closed, 1=Open, 2=Half-Open`), `circuit_breaker_fallbacks_total` (Counter), `payment_client_requests_total` (Counter: `status`), `saga_transactions_initiated_total` (Counter), `saga_transactions_success_total` (Counter), `saga_transactions_aborted_total` (Counter), `saga_compensations_executed_total` (Counter: `outcome`) | 
| **Notification** | AMQP Consumer (`orders.exchange`), `GET /notifications`, `GET /health`, `GET /metrics` | `notifications_processed_total` (Counter: `status`), `notification_processing_duration_seconds` (Histogram), `rabbitmq_queue_messages` (Gauge) | 
| **Payment** | `POST /payments`, `GET /payments`, `GET /payments/{id}`, `POST /payments/configure-faults`, `GET /payments/fault-config`, `GET /health`, `GET /metrics` | `payment_requests_total` (Counter: `http_status`), `payment_processing_duration_seconds` (Histogram), `payment_fault_injection_active` (Gauge) | 
| **Inventory (Raft)** | `POST /inventory/reserve`, `POST /inventory/release`, `GET /inventory/{event_id}`, `POST /inventory/stock`, `GET /raft/status`, `POST /raft/request-vote`, `POST /raft/append-entries`, `GET /metrics` | `raft_is_leader` (Gauge: `1=Leader, 0=Follower`), `raft_current_term` (Gauge), `raft_commit_index` (Gauge), `raft_replication_latency_seconds` (Histogram), `inventory_requests_total` (Counter: `endpoint`, `http_status`), `inventory_request_duration_seconds` (Histogram: `endpoint`), `inventory_reservations_total` (Counter: `result`), `inventory_releases_total` (Counter: `result`), `inventory_available_tickets` (Gauge: `event_id`), `inventory_total_tickets` (Gauge: `event_id`) | 

## Repository Structure

```
ticketmei-sistemas-distribuidos/
│
├── api-gateway/                  # Ingress gateway, routing & Redis rate limiter (port 8000)
│   ├── Dockerfile
│   ├── index.js
│   └── package.json
├── catalog/                      # Event catalog service & static JSON datastore (port 8001)
│   ├── data/events.json
│   ├── Dockerfile
│   ├── index.js
│   └── package.json
├── order/                        # Order service, Saga orchestrator & Circuit Breaker (port 8002)
│   ├── Dockerfile
│   ├── index.js
│   └── package.json
├── notification/                 # RabbitMQ asynchronous email notification worker (port 8003)
│   ├── Dockerfile
│   ├── index.js
│   └── package.json
├── payment/                      # Payment processor & runtime fault-injection API (port 8004)
│   ├── Dockerfile
│   ├── index.js
│   └── package.json
├── inventory/                    # 3-node Raft consensus ticket inventory engine (ports 8005 / 9005)
│   ├── data/initial-stock.json
│   ├── DECISIONS.md              # Architectural & Raft design rationale
│   ├── Dockerfile
│   ├── index.js
│   ├── package.json
│   └── raft.js
├── k6/                           # Automated load, resilience, Saga & Raft failover suites
│   ├── load-test.js
│   ├── circuit-breaker-test.js
│   ├── saga-test.js
│   └── raft-failover-test.js
├── k8s-local/                    # Kubernetes manifests for local cluster (Docker Desktop/k3s)
├── k8s-global/                   # Kubernetes manifests for global cloud cluster deployment
├── argocd/                       # ArgoCD Application CRDs for GitOps continuous delivery
│   ├── argocd-application.yaml
│   └── argocd-application-global.yaml
├── prometheus/                   # Prometheus scrape configurations
│   └── prometheus.yml
├── docs/                         # Official course specifications (Part I & Part II)
│   ├── Enunciado_Parte1.pdf
│   └── Enunciado_Parte2.pdf
├── dashboard1.json               # Grafana dashboard (Complete Local Monitoring)
├── dashboard-global.json         # Grafana dashboard (Global Cluster Monitoring)
├── docker-compose.yml            # Containerized local stack (Phases 1 & 2)
└── README.md                     # Academic project documentation
```

## Verification & Testing Guide (Phase by Phase)

### Prerequisites

* **Docker & Docker Compose** ($\ge v2.20$)

* **Kubernetes Cluster** (Docker Desktop Kubernetes or `k3s`) & **`kubectl`**

* **ArgoCD** installed in the cluster (`argocd` namespace)

### Part I — Core Microservices, Asynchronous Messaging & Kubernetes Migration

#### Phase 1: API Gateway, Catalog & Observability Stack (Docker Compose)

Validates synchronous routing (`GET /events`) and real-time Prometheus/Grafana telemetry collection.

1. Start the containerized stack:

   ```
   docker compose up -d --build api-gateway catalog prometheus grafana
   ```

2. Verify catalog retrieval through the API Gateway and direct Prometheus metrics scraping:

   ```
   curl -i http://localhost:8000/events
   curl -i http://localhost:8000/events/1
   curl -s http://localhost:8000/metrics | grep gateway_requests_total
   curl -s http://localhost:8001/metrics | grep catalog_requests_total
   ```

3. Access **Prometheus** (`http://localhost:9090`) to confirm targets are `UP` and import `dashboard1.json` into **Grafana** (`http://localhost:3000`) to inspect RPS, HTTP error rates, and $p_{95}/p_{99}$ latencies.

#### Phase 2: Order Service, Notification Worker & RabbitMQ

Validates provisional checkout creation (`POST /orders`), queue decoupling via RabbitMQ, and asynchronous notification logging.

1. Bring up the full Docker Compose environment including `order`, `notification`, and `rabbitmq`:

   ```
   docker compose up -d --build
   ```

2. Submit a valid ticket order (within the per-order limit of $4$ tickets) and verify `HTTP 201 Created`:

   ```
   curl -i -X POST http://localhost:8000/orders \
     -H "Content-Type: application/json" \
     -d '{"customer_id": 101, "event_id": 101, "total_amount": 50.0, "quantity": 2, "email": "aluno@uma.pt"}'
   ```

3. Inspect asynchronous message consumption in `notification` logs and execute the baseline containerized k6 load test:

   ```
   docker compose logs --tail=20 notification
   docker compose run --rm k6 run load-test.js
   ```

#### Phase 3: Kubernetes Migration, GitOps CI/CD & Redis Rate Limiter

Validates declarative Kubernetes orchestration, ArgoCD continuous sync, and Redis-backed IP rate limiting (`HTTP 429`).

1. Stop Docker Compose and deploy the Kubernetes namespace, local manifests, and ArgoCD application:

   ```
   docker compose down
   kubectl apply -f k8s-local/namespace.yaml
   kubectl apply -f k8s-local/
   kubectl apply -f argocd/argocd-application.yaml
   ```

2. Verify all Pods and ArgoCD sync status:

   ```
   kubectl get pods -n ticketmei
   kubectl get svc -n ticketmei
   kubectl get applications -n argocd
   ```

3. Expose the API Gateway service and burst `POST /orders` ($>5\text{ req/s}$ per IP) to verify the **Redis Rate Limiter**:

   ```
   kubectl port-forward svc/api-gateway 8000:8000 -n ticketmei &
   kubectl port-forward svc/rabbitmq 15672:15672 -n ticketmei &
   for i in {1..15}; do
     curl -s -o /dev/null -w "Request $i: HTTP %{http_code}\n" \
       -X POST http://localhost:8000/orders \
       -H "Content-Type: application/json" \
       -d '{"customer_id": 101, "event_id": 101, "total_amount": 50.0, "quantity": 1}'
   done
   ```

   *Expected outcome:* Initial requests succeed (`201`), while burst requests exceeding the threshold are rejected with `HTTP 429 Too Many Requests`.

### Part II — Fault Tolerance, Distributed Sagas, Raft Consensus & Live Demonstration

> **Setup Before Running Tests:**
> Open port-forwards for the Kubernetes services and **Grafana** (`http://localhost:3000` with `dashboard1.json` loaded). Since `k6` runs via Docker (`docker compose run --rm k6`), the scripts automatically connect to `host.docker.internal` without needing extra flags:
>
> ```
> kubectl port-forward svc/api-gateway 8000:8000 -n ticketmei &
> kubectl port-forward svc/order 8002:8002 -n ticketmei &
> kubectl port-forward svc/payment 8004:8004 -n ticketmei &
> kubectl port-forward svc/inventory 8005:8005 -n ticketmei &
> kubectl port-forward svc/grafana 3000:3000 -n ticketmei &
> ```

#### Phase 1: Payment Service & Circuit Breaker (`circuit-breaker-test.js`)

The k6 script sustains $50\text{ req/s}$ for $3\text{m}30\text{s}$: starts healthy (`30s`), automatically injects `error_rate: 0.8` and `delay_ms: 10000` into `Payment` (`120s`), and then restores `Payment` to normal (`60s`).

1. **Terminal 1 — Stream `order` logs:**

   ```
   kubectl logs -f -l app=order -n ticketmei
   ```

2. **Terminal 2 — Run the k6 Circuit Breaker test:**

   ```
   docker compose run --rm k6 run circuit-breaker-test.js
   ```

3. **What to observe in Logs & Grafana:**

   * **Logs:** `[CircuitBreaker] Transição de estado: 0 -> 1` (opens after $5$ failures with jittered retries) and `1 -> 2 -> 0` (recovers autonomously after `Payment` is restored), alongside `[Saga] Compensação concluída` releasing reserved tickets on payment failure.

   * **Grafana:** `Circuit Breaker State` jumps `0` (`CLOSED`) $\rightarrow$ `1` (`OPEN`) $\rightarrow$ `2` (`HALF-OPEN`) $\rightarrow$ `0` (`CLOSED`), `Fail-Fast Fallbacks` spikes (`HTTP 503`), and `Payment Client Requests` drops to `0 req/s` while open.

#### Phase 2: Inventory Service & Orchestrated Saga (`saga-test.js`)

The k6 script sets `event_id: 999` with **20 available tickets** and launches **1,000 simultaneous VUs** trying to buy tickets at the exact same second.

1. **Terminal 1 — Stream `order` logs:**

   ```
   kubectl logs -f -l app=order -n ticketmei
   ```

2. **Terminal 2 — Run the k6 1,000-VU Saga test:**

   ```
   docker compose run --rm k6 run saga-test.js
   ```

3. **What to observe in Logs, k6 Summary & Grafana:**

   * **k6 Thresholds & Teardown:** Confirms `saga_success_201_total == 20`, `saga_compensated_or_aborted_total == 980`, and final `available_tickets == 0` (zero overbooking), comparing latency between confirmed and aborted/compensated Sagas.

   * **Grafana:** `Saga Transactions` shows $20$ `CONFIRMED` vs. $980$ aborted/compensated, and `Inventory: Available Tickets` drops from $20$ to $0$.

#### Phase 3 (Optional): 3-Node Raft Consensus & Leader Failover (`raft-failover-test.js`)

Validates leader election, follower-to-leader write forwarding, log replication across `inventory-0`, `inventory-1`, and `inventory-2`, and live leader pod deletion mid-load.

1. **Terminal 1 — Stream `inventory` cluster logs & identify the current Leader:**

   ```
   kubectl logs -f -l app=inventory -n ticketmei --prefix=true
   ```

2. **Port-Forward to a Follower Pod (Important):**
   Point port `8005` directly to a **Follower** pod (e.g., `inventory-0` if `inventory-1` or `inventory-2` is the active leader) so the local tunnel stays alive when the leader is terminated, proving transparent follower-to-leader proxying:

   ```
   # Stop any existing port-forward on 8005 first, then bind to a follower pod:
   pkill -f "port-forward.*8005" || true

   # Verify which pod is the leader
   for p in inventory-0 inventory-1 inventory-2; do
      echo -n "$p: "
      kubectl exec -n ticketmei $p -- wget -qO- http://localhost:8005/raft/status
      echo ""
   done

   kubectl port-forward pod/<follower-pod-name> 8005:8005 -n ticketmei &
   ```

3. **Terminal 2 — Start the continuous** $100$**-VU reservation load:**

   ```
   docker compose run --rm k6 run raft-failover-test.js
   ```

4. **Terminal 3 — Delete the active Raft Leader pod mid-test:**

   ```
   kubectl delete pod <active-leader-pod> -n ticketmei
   ```

5. **What to observe in Logs, k6 Summary & Grafana:**

   * **Logs:** Surviving followers trigger an election (`Starting election for term ...`), elect a new leader (`Became LEADER in term ...`), and replicate logs to the restarted pod.

   * **k6 Teardown & Grafana:** `raft_current_term` increments, `raft_commit_index` converges identically across all $3$ pods, and `available_tickets` matches `50000 - raft_reserve_success_total` with zero overbooking.

#### Automated GitOps CI/CD Rollout (Local & Global Clusters)

1. Push any service code update to `main`:

   ```
   git add .
   git commit -m "chore(demo): update service for automated CI/CD rollout"
   git push origin main
   ```

2. **GitHub Actions** detects the modified service path, builds and pushes the new SHA-tagged image to **GHCR**, and commits the updated image tag to `k8s-local/` and `k8s-global/`.

3. **ArgoCD** automatically reconciles both clusters (`Synced` / `Healthy`) without manual `kubectl apply`:

   ```
   kubectl port-forward svc/argocd-server -n argocd 8085:443 &
   kubectl get applications -n argocd
   kubectl get pods -n ticketmei -w
   ```