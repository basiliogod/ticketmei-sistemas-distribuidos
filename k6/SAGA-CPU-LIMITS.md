# Saga test and CPU limits

Measured on 2026-12-06 on the local cluster (Docker Desktop Kubernetes, one node with 8 CPUs), using the `k8s-local` manifests.

## The limitation
With the CPU limits in `k8s-local` (and `k8s-global`), `k6/saga-test.js` **fails**:
- **The limits:** api-gateway 200m, order 200m, redis 100m. Inventory, payment, catalog and notification are 100m each.
- **What fails:** many of the 1000 simultaneous orders get no answer within the test's 15 s request timeout. k6 counts them as unexpected errors, so the thresholds fail.
- **Correctness is never affected:**
  - Every run, at every CPU level tested, ended with exactly 20 orders confirmed and the event's stock at 0, so no overbooking.
  - When the pods were inspected after the first failing run, every order had eventually finished correctly. They were still waiting in line at the gateway and Order when k6 gave up on them.
- **Inventory is not the bottleneck:** its reserve calls averaged about 1.7 ms each.

## Method
- **How k6 ran:** as a pod inside the cluster, calling the services by their internal names: `BASE_URL=http://api-gateway:8000`, plus `INVENTORY_URL`, `ORDER_URL` and `PAYMENT_URL`. This keeps the test machine and `kubectl port-forward` out of the measurement.
- **How limits were changed:** only in the running cluster, with `kubectl set resources`, and only for api-gateway, order and redis. Every other service kept its manifest value.
- **Pass:** all three k6 thresholds met:
  - `saga_success_201_total == 20`
  - `saga_compensated_or_aborted_total == 980`
  - `saga_unexpected_errors_total == 0`
- **After the tests:** the limits were restored by re-applying the manifests.

## Results

### Raising the three services together
| gateway / order / redis | Runs passed | Slowest request (passing runs) |
|---|---|---|
| 200m / 200m / 100m (current) | 0 of 2 | – (timeouts at 15 s) |
| 300m / 300m / 150m | 0 of 1 | – |
| 400m / 400m / 200m | 3 of 4 | 11.2–12.8 s |
| 500m / 500m / 250m | 3 of 4 | 9.6–12.5 s |
| 750m / 750m / 375m | 3 of 3 | 6.9–9.7 s |
| 1 / 1 / 1 CPU | 4 of 4 | 7.8–10.8 s |

### Raising one service at a time (the others at their current values)
| gateway / order / redis | Runs passed | Notes |
|---|---|---|
| **1** / 200m / 100m | 0 of 2 | Connections become fast (max 0.2 s), but requests wait on Order |
| 200m / **1** / 100m | 0 of 2 | Connecting to the gateway still takes up to 11 s |
| 200m / 200m / **1** | 0 of 2 | No improvement |
| **1** / **1** / 100m | 2 of 2 | Slowest 8.9–12.1 s |
| **750m** / **750m** / 100m | 3 of 3 | Slowest 6.2–9.0 s |

## Conclusion
- **Both api-gateway and order** must be raised; neither alone is enough. Redis can stay at 100m.
- **Lowest level that passed at all:** about **400m** each for the gateway and Order. It is unreliable: 1 of 4 runs failed at 400m and at 500m, and the slowest requests came within about 2–3 s of the 15 s timeout.
- **Recommended:** **750m each for api-gateway and order**, with redis at 100m. That passed 6 of 6 runs, and the slowest request stayed at or under 9.7 s, about 5 s below the timeout.

## Caveats
- **These numbers come from the local node** (8 CPUs, shared with every other pod and the k6 pod). The global cluster has its own CPU cap, set outside this project, so a manifest limit above that cap has no effect there. The global cluster's cap was not measured.
- **The k6 pod itself shares the node's CPU in these runs.** In the global cluster k6 may run elsewhere, which changes the load.
- **Few runs per setting.** The results varied noticeably between identical runs, so treat the pass points as estimates, not exact thresholds.
- **If the global cap is below about 750m** for these services, the test may fail there even though the Saga logic is correct. One option is running more replicas of the api-gateway: it is stateless (its rate-limit counters live in Redis). **Order cannot simply be replicated:** its orders, order-id counter and circuit-breaker state are in memory per process.
