// =============================================================================
// Inventory Service (port 8005)
// -----------------------------------------------------------------------------
// Owns the ticket stock of each event (inventory_db). Called by the Order
// service, which orchestrates the checkout Saga:
//   1. POST /inventory/reserve  -> reserve and decrement stock (RF3)
//   2. POST /payments           -> (Payment service)
//   3. POST /inventory/release  -> compensation if the payment fails (RF5)
//
// Every design decision (and the decisions still open) is documented in
// inventory/DECISIONS.md. References like [D3] point to that file.
// =============================================================================

const fs = require('fs');
const path = require('path');
const express = require('express');
const client = require('prom-client');

client.collectDefaultMetrics();

const app = express();

const PORT = process.env.PORT || 8005;

// =============================================================================
// DATA (inventory_db) - kept in memory, like the other services [D13]
// =============================================================================

// event_id -> { event_id, total_tickets, available_tickets }
const inventoryDb = new Map();

// order_id -> { order_id, event_id, quantity, status, reserved_at, released_at }
// Lets a release only return what was actually reserved, and only once [D6].
const reservationsDb = new Map();

const RESERVATION_STATUS = {
  RESERVED: 'RESERVED',
  RELEASED: 'RELEASED',
};


// =============================================================================
// PROMETHEUS METRICS [D9]
// =============================================================================
const inventoryRequestsTotal = new client.Counter({
  name: 'inventory_requests_total',
  help: 'Total requests received by the Inventory service',
  labelNames: ['endpoint', 'http_status'],
});

const inventoryRequestDurationSeconds = new client.Histogram({
  name: 'inventory_request_duration_seconds',
  help: 'Duration of Inventory requests in seconds',
  labelNames: ['endpoint'],
  buckets: [0.001, 0.005, 0.01, 0.05, 0.1, 0.25, 0.5, 1],
});

const inventoryReservationsTotal = new client.Counter({
  name: 'inventory_reservations_total',
  help: 'Reservation attempts by result',
  labelNames: ['result'], // reserved | out_of_stock | event_not_found | invalid
});

const inventoryReleasesTotal = new client.Counter({
  name: 'inventory_releases_total',
  help: 'Release (compensation) attempts by result',
  labelNames: ['result'], // released | already_released | not_found | conflict | invalid
});

const inventoryAvailableTickets = new client.Gauge({
  name: 'inventory_available_tickets',
  help: 'Tickets still available per event',
  labelNames: ['event_id'],
});

const inventoryTotalTickets = new client.Gauge({
  name: 'inventory_total_tickets',
  help: 'Total tickets to sell per event',
  labelNames: ['event_id'],
});

for (const result of ['reserved', 'out_of_stock', 'event_not_found', 'invalid']) {
  inventoryReservationsTotal.inc({ result }, 0);
}
for (const result of ['released', 'already_released', 'not_found', 'conflict', 'invalid']) {
  inventoryReleasesTotal.inc({ result }, 0);
}

function updateStockGauges(event) {
  const labels = { event_id: String(event.event_id) };
  inventoryAvailableTickets.set(labels, event.available_tickets);
  inventoryTotalTickets.set(labels, event.total_tickets);
}

// Request metrics. The endpoint label uses the route pattern
// (/inventory/:event_id), not the raw URL, to keep label cardinality low.
app.use((req, res, next) => {
  if (req.path === '/metrics') return next();
  const start = process.hrtime.bigint();
  res.on('finish', () => {
    const endpoint = req.route ? req.route.path : 'unmatched';
    const seconds = Number(process.hrtime.bigint() - start) / 1e9;
    inventoryRequestDurationSeconds.observe({ endpoint }, seconds);
    inventoryRequestsTotal.inc({ endpoint, http_status: String(res.statusCode) });
  });
  next();
});

// Registered after the metrics middleware so malformed bodies are counted too
app.use(express.json());

// =============================================================================
// VALIDATION [D2][D14]
// =============================================================================

const isPositiveInt = (v) => Number.isInteger(v) && v > 0;
const isNonNegativeInt = (v) => Number.isInteger(v) && v >= 0;

// event_id: Order and the k6 tests send numbers (101), Catalog's ids are
// strings ("evt-101"). 101, "101" and "evt-101" are the same event, stored
// under the number 101. Returns null for anything else [D14].
const EVENT_ID_ERROR = 'event_id must be a positive integer (e.g. 101) or a Catalog id (e.g. "evt-101").';

function parseEventId(value) {
  if (isPositiveInt(value)) return value;
  if (typeof value === 'string') {
    const match = /^(?:evt-)?([1-9]\d*)$/.exec(value);
    if (match) return Number(match[1]);
  }
  return null;
}

// =============================================================================
// INITIAL STOCK (optional seed) [D16]
// -----------------------------------------------------------------------------
// On by default: loads data/initial-stock.json at startup.
// To turn it off, set SEED_INITIAL_STOCK=false (or empty the file to []).
// The file is validated like POST /inventory/stock; an invalid file stops the
// service at startup instead of running with partial stock.
// =============================================================================
const SEED_INITIAL_STOCK = (process.env.SEED_INITIAL_STOCK || 'true').toLowerCase() !== 'false';
const INITIAL_STOCK_FILE = path.join(__dirname, 'data', 'initial-stock.json');

function loadInitialStock() {
  if (!SEED_INITIAL_STOCK) {
    console.log('Inventory: initial stock seeding disabled (SEED_INITIAL_STOCK=false).');
    return;
  }

  const entries = JSON.parse(fs.readFileSync(INITIAL_STOCK_FILE, 'utf8'));
  if (!Array.isArray(entries)) {
    throw new Error(`${INITIAL_STOCK_FILE} must contain a JSON array.`);
  }

  entries.forEach((entry, i) => {
    const eventId = parseEventId(entry.event_id);
    const { total_tickets, available_tickets } = entry;
    if (eventId === null) throw new Error(`Seed entry ${i}: ${EVENT_ID_ERROR}`);
    if (!isNonNegativeInt(total_tickets) || !isNonNegativeInt(available_tickets) || available_tickets > total_tickets) {
      throw new Error(`Seed entry ${i}: total_tickets and available_tickets must be integers >= 0, with available <= total.`);
    }
    if (inventoryDb.has(eventId)) throw new Error(`Seed entry ${i}: event ${eventId} appears twice.`);
    inventoryDb.set(eventId, { event_id: eventId, total_tickets, available_tickets });
  });

  console.log(`Inventory: seeded ${entries.length} event(s) from ${INITIAL_STOCK_FILE}.`);
}

loadInitialStock();
inventoryDb.forEach(updateStockGauges);

// Validates the body shared by reserve and release: { event_id, quantity, order_id }.
// Returns { error } or { event_id, quantity, order_id } with event_id normalized.
function parseReservationBody(body) {
  const { event_id, quantity, order_id } = body || {};
  const eventId = parseEventId(event_id);
  if (eventId === null) return { error: EVENT_ID_ERROR };
  if (!isPositiveInt(quantity)) return { error: 'quantity must be a positive integer.' };
  if (!isPositiveInt(order_id)) return { error: 'order_id must be a positive integer.' };
  return { event_id: eventId, quantity, order_id };
}

// =============================================================================
// ENDPOINTS
// =============================================================================

// POST /inventory/reserve - reserve and decrement stock before the payment (RF3)
//
// The check and the decrement run synchronously, with no await between them.
// Node.js runs one handler at a time, so two concurrent reservations can never
// both see the same last ticket: no overbooking [D4].
app.post('/inventory/reserve', (req, res) => {
  const { error, event_id, quantity, order_id } = parseReservationBody(req.body);
  if (error) {
    inventoryReservationsTotal.inc({ result: 'invalid' });
    return res.status(400).json({ error });
  }

  const event = inventoryDb.get(event_id);
  if (!event) {
    inventoryReservationsTotal.inc({ result: 'event_not_found' });
    return res.status(404).json({ error: `Event ${event_id} does not exist in the inventory.` });
  }

  if (event.available_tickets < quantity) {
    inventoryReservationsTotal.inc({ result: 'out_of_stock' });
    return res.status(409).json({
      error: `Not enough stock for event ${event_id}: requested ${quantity}, available ${event.available_tickets}.`,
      available_tickets: event.available_tickets,
    });
  }

  event.available_tickets -= quantity;

  // Every reserve takes stock. A reused order_id replaces the previous record:
  // Order numbers orders from 1 in memory, so ids repeat after it restarts [D5].
  const replaced = reservationsDb.get(order_id);
  if (replaced) {
    console.warn(`Inventory: order_id ${order_id} reused; previous ${replaced.status} reservation replaced.`);
  }

  const reservation = {
    order_id,
    event_id,
    quantity,
    status: RESERVATION_STATUS.RESERVED,
    reserved_at: new Date().toISOString(),
    released_at: null,
  };
  reservationsDb.set(order_id, reservation);
  updateStockGauges(event);
  inventoryReservationsTotal.inc({ result: 'reserved' });

  return res.status(201).json({
    message: 'Tickets reserved.',
    reservation,
    stock: event,
    replaced_previous_reservation: Boolean(replaced),
  });
});

// POST /inventory/release - compensation: return the reserved tickets (RF5)
//
// Only returns tickets that were actually reserved for that order_id, and only
// once. Order retries the release up to 3 times, so a retry after a lost
// response must not add the tickets back twice [D6].
app.post('/inventory/release', (req, res) => {
  const { error, event_id, quantity, order_id } = parseReservationBody(req.body);
  if (error) {
    inventoryReleasesTotal.inc({ result: 'invalid' });
    return res.status(400).json({ error });
  }

  const reservation = reservationsDb.get(order_id);
  if (!reservation) {
    inventoryReleasesTotal.inc({ result: 'not_found' });
    return res.status(404).json({ error: `No reservation found for order_id ${order_id}.` });
  }

  if (reservation.event_id !== event_id || reservation.quantity !== quantity) {
    inventoryReleasesTotal.inc({ result: 'conflict' });
    return res.status(409).json({
      error: 'event_id/quantity do not match the reservation of this order.',
      reservation,
    });
  }

  if (reservation.status === RESERVATION_STATUS.RELEASED) {
    inventoryReleasesTotal.inc({ result: 'already_released' });
    return res.status(200).json({ message: 'Reservation was already released.', reservation });
  }

  const event = inventoryDb.get(event_id);
  event.available_tickets += quantity;
  reservation.status = RESERVATION_STATUS.RELEASED;
  reservation.released_at = new Date().toISOString();
  updateStockGauges(event);
  inventoryReleasesTotal.inc({ result: 'released' });

  return res.status(200).json({ message: 'Tickets returned to stock.', reservation, stock: event });
});

// GET /inventory/:event_id - current stock of an event
app.get('/inventory/:event_id', (req, res) => {
  const eventId = parseEventId(req.params.event_id);
  if (eventId === null) {
    return res.status(400).json({ error: EVENT_ID_ERROR });
  }
  const event = inventoryDb.get(eventId);
  if (!event) {
    return res.status(404).json({ error: `Event ${eventId} does not exist in the inventory.` });
  }
  return res.json(event);
});

// POST /inventory/stock - create or replace an event's stock [D7]
app.post('/inventory/stock', (req, res) => {
  const { total_tickets, available_tickets } = req.body || {};
  const event_id = parseEventId((req.body || {}).event_id);

  if (event_id === null) {
    return res.status(400).json({ error: EVENT_ID_ERROR });
  }
  if (!isNonNegativeInt(total_tickets)) {
    return res.status(400).json({ error: 'total_tickets must be an integer >= 0.' });
  }
  if (!isNonNegativeInt(available_tickets)) {
    return res.status(400).json({ error: 'available_tickets must be an integer >= 0.' });
  }
  if (available_tickets > total_tickets) {
    return res.status(400).json({ error: 'available_tickets cannot be greater than total_tickets.' });
  }

  const existed = inventoryDb.has(event_id);
  const event = { event_id, total_tickets, available_tickets };
  inventoryDb.set(event_id, event);

  // Reservations of the replaced stock no longer apply to the new values [D8].
  let discardedReservations = 0;
  if (existed) {
    for (const [orderId, reservation] of reservationsDb) {
      if (reservation.event_id === event_id) {
        reservationsDb.delete(orderId);
        discardedReservations++;
      }
    }
  }

  updateStockGauges(event);
  return res.status(existed ? 200 : 201).json({
    message: existed ? 'Stock replaced.' : 'Stock created.',
    stock: event,
    discarded_reservations: discardedReservations,
  });
});

// GET /metrics - Prometheus metrics
app.get('/metrics', async (req, res) => {
  res.set('Content-Type', client.register.contentType);
  res.end(await client.register.metrics());
});

// Malformed JSON body -> 400 instead of Express's default HTML error page
app.use((err, req, res, next) => {
  if (err.type === 'entity.parse.failed') {
    return res.status(400).json({ error: 'Request body is not valid JSON.' });
  }
  return next(err);
});

app.listen(PORT, () => {
  console.log(`Inventory Service running on port ${PORT}`);
});
