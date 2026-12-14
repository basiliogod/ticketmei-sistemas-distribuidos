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
const http = require('http');
const express = require('express');
const client = require('prom-client');
const os = require('os');
client.register.setDefaultLabels({
  pod: process.env.HOSTNAME || os.hostname(),
});

const { RaftNode } = require('./raft');

client.collectDefaultMetrics();

const app = express();

const PORT = process.env.PORT || 8005;
const RAFT_PORT = process.env.RAFT_PORT || 9005;
const NODE_ID = process.env.NODE_ID || 'inventory-0';
const RAFT_PEERS = process.env.RAFT_PEERS || '';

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

// Raft consensus metrics (Phase 3)
const raftIsLeader = new client.Gauge({
  name: 'raft_is_leader',
  help: 'Role of this node in the Raft cluster (1=Leader, 0=Follower)',
});

const raftCurrentTerm = new client.Gauge({
  name: 'raft_current_term',
  help: 'Current Raft election term',
});

const raftCommitIndex = new client.Gauge({
  name: 'raft_commit_index',
  help: 'Last log index committed by Raft',
});

const raftReplicationLatencySeconds = new client.Histogram({
  name: 'raft_replication_latency_seconds',
  help: 'Time to replicate and commit a log entry from leader to majority of followers',
  buckets: [0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1],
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
  const validOrderId =
    isPositiveInt(order_id) || (typeof order_id === 'string' && order_id.trim().length > 0);
  if (!validOrderId) return { error: 'order_id must be a positive integer or non-empty string.' };
  return { event_id: eventId, quantity, order_id };
}

// =============================================================================
// RAFT STATE MACHINE & CONSENSUS
// =============================================================================

// Aplica um comando de reserva de tickets que altera o estado do inventário.
function applyReserveCommand({ event_id, quantity, order_id, timestamp }) {
  const event = inventoryDb.get(event_id);
  if (!event) {
    inventoryReservationsTotal.inc({ result: 'event_not_found' });
    return { status: 404, body: { error: `Event ${event_id} does not exist in the inventory.` } };
  }

  if (event.available_tickets < quantity) {
    inventoryReservationsTotal.inc({ result: 'out_of_stock' });
    return {
      status: 409,
      body: {
        error: `Not enough stock for event ${event_id}: requested ${quantity}, available ${event.available_tickets}.`,
        available_tickets: event.available_tickets,
      },
    };
  }

  event.available_tickets -= quantity;

  const replaced = reservationsDb.get(order_id);
  const reservation = {
    order_id,
    event_id,
    quantity,
    status: RESERVATION_STATUS.RESERVED,
    reserved_at: timestamp,
    released_at: null,
  };
  reservationsDb.set(order_id, reservation);
  updateStockGauges(event);
  inventoryReservationsTotal.inc({ result: 'reserved' });

  return {
    status: 201,
    body: {
      message: 'Tickets reserved.',
      reservation,
      stock: event,
      replaced_previous_reservation: Boolean(replaced),
    },
  };
}

// Aplica um comando de liberação de tickets que altera o estado do inventário.
function applyReleaseCommand({ event_id, quantity, order_id, timestamp }) {
  const reservation = reservationsDb.get(order_id);
  if (!reservation) {
    inventoryReleasesTotal.inc({ result: 'not_found' });
    return { status: 404, body: { error: `No reservation found for order_id ${order_id}.` } };
  }

  if (reservation.event_id !== event_id || reservation.quantity !== quantity) {
    inventoryReleasesTotal.inc({ result: 'conflict' });
    return {
      status: 409,
      body: {
        error: 'event_id/quantity do not match the reservation of this order.',
        reservation,
      },
    };
  }

  if (reservation.status === RESERVATION_STATUS.RELEASED) {
    inventoryReleasesTotal.inc({ result: 'already_released' });
    return { status: 200, body: { message: 'Reservation was already released.', reservation } };
  }

  const event = inventoryDb.get(event_id);
  event.available_tickets += quantity;
  reservation.status = RESERVATION_STATUS.RELEASED;
  reservation.released_at = timestamp;
  updateStockGauges(event);
  inventoryReleasesTotal.inc({ result: 'released' });

  return { status: 200, body: { message: 'Tickets returned to stock.', reservation, stock: event } };
}

// Aplica um comando de configuração de stock que altera o estado do inventário.
function applySetStockCommand({ event_id, total_tickets, available_tickets }) {
  const existed = inventoryDb.has(event_id);
  const event = { event_id, total_tickets, available_tickets };
  inventoryDb.set(event_id, event);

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
  return {
    status: existed ? 200 : 201,
    body: {
      message: existed ? 'Stock replaced.' : 'Stock created.',
      stock: event,
      discarded_reservations: discardedReservations,
    },
  };
}

// Aplica um comando de máquina de estados que altera o estado do inventário.
function applyStateMachineCommand(command) {
  switch (command.type) {
    case 'RESERVE':
      return applyReserveCommand(command);
    case 'RELEASE':
      return applyReleaseCommand(command);
    case 'SET_STOCK':
      return applySetStockCommand(command);
    default:
      return { status: 500, body: { error: `Unknown Raft command type: ${command.type}` } };
  }
}

const raft = new RaftNode({
  nodeId: NODE_ID,
  raftPort: RAFT_PORT,
  httpPort: PORT,
  peersRaw: RAFT_PEERS,
  applyCommand: applyStateMachineCommand,
  metrics: {
    raftIsLeader,
    raftCurrentTerm,
    raftCommitIndex,
    raftReplicationLatencySeconds,
  },
});

function forwardToLeader(target, req, res) {
  const payload = JSON.stringify(req.body || {});
  const proxyReq = http.request(
    {
      hostname: target.host,
      port: target.port,
      path: req.originalUrl,
      method: req.method,
      headers: {
        'Content-Type': 'application/json',
        'Content-Length': Buffer.byteLength(payload),
      },
      timeout: 4000,
    },
    (proxyRes) => {
      let raw = '';
      proxyRes.on('data', (chunk) => {
        raw += chunk;
      });
      proxyRes.on('end', () => {
        res.status(proxyRes.statusCode || 502);
        res.set('Content-Type', proxyRes.headers['content-type'] || 'application/json');
        res.send(raw);
      });
    }
  );

  proxyReq.on('timeout', () => {
    proxyReq.destroy();
    if (!res.headersSent) {
      res.status(503).json({ error: 'Raft leader proxy timeout during failover.' });
    }
  });
  proxyReq.on('error', () => {
    if (!res.headersSent) {
      res.status(503).json({ error: 'Raft leader unreachable during failover.' });
    }
  });
  proxyReq.write(payload);
  proxyReq.end();
}

async function executeReplicatedWrite(req, res, command) {
  if (!raft.getStatus().isLeader) {
    const target = raft.getLeaderHttpTarget();
    if (!target) {
      return res.status(503).json({ error: 'Raft leader election in progress, try again.' });
    }
    return forwardToLeader(target, req, res);
  }

  const outcome = await raft.propose(command);
  if (outcome.notLeader) {
    const target = raft.getLeaderHttpTarget();
    if (!target) {
      return res.status(503).json({ error: 'Raft leader election in progress, try again.' });
    }
    return forwardToLeader(target, req, res);
  }

  if (!outcome.committed) {
    return res.status(503).json({ error: outcome.error || 'Raft replication failed during failover.' });
  }

  return res.status(outcome.result.status).json(outcome.result.body);
}

// =============================================================================
// ENDPOINTS
// =============================================================================

// POST /inventory/reserve - reserve and decrement stock before the payment (RF3)
app.post('/inventory/reserve', async (req, res) => {
  const { error, event_id, quantity, order_id } = parseReservationBody(req.body);
  if (error) {
    inventoryReservationsTotal.inc({ result: 'invalid' });
    return res.status(400).json({ error });
  }

  return executeReplicatedWrite(req, res, {
    type: 'RESERVE',
    event_id,
    quantity,
    order_id,
    timestamp: new Date().toISOString(),
  });
});

// POST /inventory/release - compensation: return the reserved tickets (RF5)
app.post('/inventory/release', async (req, res) => {
  const { error, event_id, quantity, order_id } = parseReservationBody(req.body);
  if (error) {
    inventoryReleasesTotal.inc({ result: 'invalid' });
    return res.status(400).json({ error });
  }

  return executeReplicatedWrite(req, res, {
    type: 'RELEASE',
    event_id,
    quantity,
    order_id,
    timestamp: new Date().toISOString(),
  });
});

// GET /raft/status - inspect Raft node role, term, and commitIndex
app.get('/raft/status', (req, res) => {
  return res.json(raft.getStatus());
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
app.post('/inventory/stock', async (req, res) => {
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

  return executeReplicatedWrite(req, res, {
    type: 'SET_STOCK',
    event_id,
    total_tickets,
    available_tickets,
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
  console.log(`Inventory Service (${NODE_ID}) running on port ${PORT}`);
  raft.start();
});

process.on('SIGTERM', () => process.exit(0));
process.on('SIGINT', () => process.exit(0));
