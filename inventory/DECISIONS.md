# Inventory Service – design decisions

The Inventory service (port 8005) owns the ticket stock (`inventory_db`). The Order service calls it as the first step of the checkout Saga and again to compensate when a payment fails.

These were the sources, in this order of priority:
1. **The given specification:**
   - Endpoints: `POST /inventory/reserve`, `POST /inventory/release`, `GET /inventory/{event_id}`, `POST /inventory/stock` and `GET /metrics`.
   - Data model: `event_id`, `total_tickets` (integer) and `available_tickets` (integer).
2. **Functional requirements:**
   - **RF3:** reserve and safely decrement the event stock in Inventory before the payment is processed.
   - **RF5:** if the payment fails during checkout, run a compensation action that returns the reserved ticket to Inventory.
3. **`docs/Enunciado_Parte2.pdf`:**
   - RNF2: every service exposes `/metrics`.
   - RNF5 (optional): Raft.
   - RNF6: an orchestrated Saga.
   - The k6 test: 20 tickets, 1000 VUs at once.
4. **`attachments/canvas.png`:**
   - Inventory is Phase 5.
   - Order calls it over HTTP.
   - It owns its own `inventory_db`.
   - Prometheus scrapes it.
5. **The code that already calls Inventory:** `order/index.js` and `k6/saga-test.js`. They fix the request and response formats.

Where none of these settled a point, the user decided it (D13–D16).

---

## Decisions taken

### D1 – Scope
- Only the endpoints and data model in the specification are implemented.
- Raft is not implemented. The brief marks it as optional (RNF5, Phase 3 bonus), and the given specification doesn't include it.
- The service runs as a single process with **1 replica**, as already set in `k8s-local` and `k8s-global`. D4 depends on this.

### D2 – Request format: `{event_id, quantity, order_id}`
- **Source:** `reserveInventory()` and `releaseInventoryCompensation()` in `order/index.js` both send exactly this body.
- **`order_id` is required.** Order always sends it, and it is what makes D5 and D6 possible. It is not part of the stock data model; it is stored only in the reservations table.
- **`quantity` must be a positive integer, with no upper limit in Inventory.** The 4-ticket limit is Order's rule (RF2), and Order already enforces it.
- **`event_id` can be a number or a Catalog id:** `101`, `"101"` and `"evt-101"` are the same event. See D14.

### D3 – Response codes

**`POST /inventory/reserve`**
| Status | Meaning |
|---|---|
| 201 | Reserved |
| 400 | Invalid input |
| 404 | Unknown event |
| 409 | Not enough stock |

Why these codes:
- `order/index.js` passes 400, 404 and 409 from reserve straight back to the client, and maps any other failure to 409.
- `k6/saga-test.js` counts 409 as an aborted Saga, so running out of stock **must** return 409.

**`POST /inventory/release`**
| Status | Meaning |
|---|---|
| 200 | Released, or already released earlier (idempotent) |
| 400 | Invalid input |
| 404 | No reservation for this `order_id` |
| 409 | `event_id` or `quantity` doesn't match the reservation |

Order treats any non-2xx as a failed compensation and retries.

**`GET /inventory/{event_id}`**
| Status | Meaning |
|---|---|
| 200 | Returns `{event_id, total_tickets, available_tickets}`, the fields `saga-test.js` reads |
| 400 | Invalid id |
| 404 | Unknown event |

**`POST /inventory/stock`:** see D7.

### D4 – Safe decrement, no overbooking (RF3)
- The stock check and the decrement in `/inventory/reserve` run synchronously, with no `await` between them.
- Node.js runs one request handler at a time, so two concurrent requests can't both take the last ticket.
- This holds **only while there is a single process or replica** (D1). Several replicas would each have their own stock and would oversell. That problem is what the optional Raft phase addresses.

### D5 – Every reserve takes stock; a reused `order_id` replaces the old record
- Each successful reserve decrements the stock and records the reservation under its `order_id`.
- If that `order_id` already has a record, the new reservation replaces it. The service logs a warning, and the response includes `replaced_previous_reservation: true`.
- **Why:**
  - Order numbers its orders from 1 in memory (`currentOrderId = 1` in `order/index.js`), so after an Order restart the ids start again at 1. Inventory can't tell a reused id from a duplicate request.
  - **Rejected alternative: making reserve idempotent per `order_id`** (repeat returns 200 and takes no stock). After an Order restart, a new order reusing an old id for the same event and quantity would be confirmed without taking stock. That is overselling, which breaks RF3.
  - **Rejected alternative: rejecting a reused `order_id` with 409.** Real new orders would fail after every Order restart.
- **Consequences:**
  - A duplicated reserve request would take stock twice. Nothing sends one today: Order doesn't retry reserve.
  - If Order restarts in the middle of a Saga, the replaced reservation's tickets stay out of stock. Order lost that Saga when it restarted, so nothing would have released those tickets anyway.

### D6 – Release returns only what was reserved, and only once (RF5)
- A release must match a recorded reservation: the same `order_id`, `event_id` and `quantity`. Releasing that reservation a second time returns 200 and changes nothing.
- **Why:**
  - Order retries the release up to 3 times, with a 3 s timeout each. If Inventory processes a release but the response is lost, Order sends it again. Without this rule, the tickets would be added back twice and the stock would exceed `total_tickets`.
  - A release for an order that never reserved anything can't create tickets out of nothing.

### D7 – `POST /inventory/stock` creates or replaces
- **Body:** `{event_id, total_tickets, available_tickets}`. This is what `saga-test.js` sends.
- **Responses:**
  - 201 when the event is new.
  - 200 when it replaces existing stock.
  - 400 for invalid input.
- **Why replace rather than reject an existing event:** `saga-test.js` sets event 999 to 20 tickets in `setup()` on every run, and accepts 200 or 201.
- **Both counts are required, and nothing is filled in by default.** `available_tickets` must be ≤ `total_tickets`, and both must be integers ≥ 0.

### D8 – Replacing stock discards that event's reservations
- When `/inventory/stock` replaces an existing event, its reservations are deleted, because they referred to the old numbers. The response reports how many were discarded.
- **Consequence:** a later release for one of those orders returns 404. Order will log it as a failed compensation, and the replaced stock stays as it was set.
- **Why:** to keep stock from ever going above `total_tickets` after a reset.

### D9 – Metrics
Part 2 of the brief names no Inventory-specific metrics; the Raft metrics belong to the optional Phase 3. These names follow the pattern of the existing services:

| Metric | Type | Labels |
|---|---|---|
| `inventory_requests_total` | Counter | `endpoint` (route pattern), `http_status` |
| `inventory_request_duration_seconds` | Histogram | `endpoint` |
| `inventory_reservations_total` | Counter | `result`: `reserved`, `out_of_stock`, `event_not_found`, `invalid` |
| `inventory_releases_total` | Counter | `result`: `released`, `already_released`, `not_found`, `conflict`, `invalid` |
| `inventory_available_tickets` | Gauge | `event_id` |
| `inventory_total_tickets` | Gauge | `event_id` |

Default Node.js process metrics are also exposed, as in the other services.

### D10 – Infrastructure unchanged
- The port (8005, from `PORT`) comes from docker-compose and the `INVENTORY_PORT` configmap key.
- `Dockerfile`, `package.json`, the k8s manifests, the Prometheus config and CI already include Inventory and were not changed.
- The only file added besides `index.js` and this document is `data/initial-stock.json` (D16).

### D11 – A malformed JSON body returns 400
It gets a JSON error instead of Express's default HTML error page.

### D12 – AI usage
The brief asks that AI tool usage be identified. This service and this document were written with **Claude Code (Anthropic)**.

### D13 – Storage: in memory (was OPEN-3; decided by the user)
- **Rule given:** Inventory uses the same kind of storage as the other services.
- **What they use:** Order (`ordersDb`), Payment (`paymentDb`) and Notification (`notificationDb`) all keep their data in an in-memory `Map`. Catalog only reads a static `events.json`.
- **So:** `inventory_db` and the reservations are in-memory `Map`s. Stock and reservations reset when the service restarts, and a release after a restart returns 404.
- If the other services move to persistent databases, Inventory should move with them. `k8s-global/pvc.yaml` (`app-shared-storage`) exists but no deployment mounts it yet.

### D14 – `event_id` accepts numbers and Catalog ids (was OPEN-2; decided by the user)
- **Rule given:** don't break existing functionality, or functionality that is obviously intended.
- **Existing:** Order and the k6 tests send numeric ids (`101`, `999`).
- **Obviously intended:**
  - A client browses events in Catalog (RF1), whose ids are strings like `"evt-101"`, then buys tickets with `POST /orders` (RF2).
  - Order passes the `event_id` through to Inventory unchanged.
  - Accepting only numbers would reject that flow with 400.
- **So:**
  - `101`, `"101"` and `"evt-101"` are the same event, stored under the number `101`. This applies to the request bodies of `reserve`, `release` and `stock`, and to the URL of `GET /inventory/{event_id}`.
  - Responses return `event_id` as a number.
  - Anything else gets 400, for example `"abc"`, `0`, `-1` or `"evt-0"`.
- A reservation made with `"evt-101"` can be released with `101`, and the other way round. Both are normalized before they're compared.

### D15 – Language: English (was OPEN-4; decided by the user)
Code comments and this document are in English.

### D16 – Startup stock: seeded from a data file, on by default (was OPEN-1; decided by the user)
- **What happens:** at startup Inventory loads `data/initial-stock.json`, which holds events 101–104 with Catalog's `total_tickets` (60000, 50000, 55000, 20000).
  - All tickets start as available.
  - The numbers are copied into Inventory's own file rather than read from Catalog, because each service owns its data.
- **Why:** `k6/load-test.js`, `k6/circuit-breaker-test.js` and Order's fallback (`event_id || 101`) all buy event 101. Without this seed they would get 404.
- **Not hardcoded.** The loader knows no event ids; everything comes from the file.
- **To turn it off,** use either option. No code change is needed.
  - Set the environment variable `SEED_INITIAL_STOCK=false`. Inventory then starts empty, and events are created with `POST /inventory/stock`. Any value other than `false` (case-insensitive) leaves seeding on.
  - Replace the file's contents with `[]`.
- **To change what is seeded,** edit `data/initial-stock.json`.
  - Each entry is `{event_id, total_tickets, available_tickets}`.
  - `event_id` accepts the same formats as the API (D14).
- **Validation:** entries are validated like `POST /inventory/stock`, and duplicate events aren't allowed. An invalid or missing file **stops the service at startup** with an error, instead of letting it run with partial stock. This applies only while seeding is on.
- **Infrastructure:**
  - `SEED_INITIAL_STOCK` is not set in docker-compose or the k8s manifests, so seeding is on by default.
  - To turn it off there, add the variable to the `inventory` service, or to the container's `env` in `k8s-local`/`k8s-global`.
  - The Dockerfile's `COPY . .` already includes `data/`.
- **Interaction with `POST /inventory/stock`:** seeded events can be replaced like any other (D7). The seed only runs at startup, so because storage is in memory (D13), every restart goes back to the seeded values.

---

## Open decisions

None.
