const express = require('express');
const amqp = require('amqplib');
const client = require('prom-client');

client.collectDefaultMetrics();

const app = express();
app.use(express.json());

const PORT = process.env.PORT || 8002;
const INVENTORY_URL = process.env.INVENTORY_URL || 'http://inventory:8005';
const PAYMENT_URL = process.env.PAYMENT_URL || 'http://payment:8004';

function getRabbitMQUrl() {
  if (process.env.RABBITMQ_HOST) {
    const user = encodeURIComponent(process.env.RABBITMQ_USER || '');
    const pass = encodeURIComponent(process.env.RABBITMQ_PASSWORD || '');
    const host = process.env.RABBITMQ_HOST;
    const rawVhost = process.env.RABBITMQ_VHOST || '/';
    const vhostClean = rawVhost.replace(/^\//, '');
    const vhostPath = vhostClean ? `/%2F${encodeURIComponent(vhostClean)}` : '';
    return `amqp://${user}:${pass}@${host}:5672${vhostPath}`;
  }
  return process.env.RABBITMQ_URL || 'amqp://guest:guest@rabbitmq:5672';
}

const RABBITMQ_URL = getRabbitMQUrl();

const EXCHANGE_NAME = 'orders.exchange';
const QUEUE_NAME = 'order_notifications';

// ============================================================================
// MÉTRICAS PROMETHEUS (Fase 1 + Fase 2 Sagas)
// ============================================================================
const ordersInitiatedTotal = new client.Counter({
  name: 'orders_initiated_total',
  help: 'Total de encomendas iniciadas no servico Order',
  labelNames: ['status'],
});

const circuitBreakerStateGauge = new client.Gauge({
  name: 'circuit_breaker_state',
  help: 'Estado do Circuit Breaker: 0=Closed, 1=Open, 2=Half-Open',
});

const circuitBreakerFallbacksTotal = new client.Counter({
  name: 'circuit_breaker_fallbacks_total',
  help: 'Total de vezes que o fallback do Circuit Breaker foi acionado',
});

const paymentClientRequestsTotal = new client.Counter({
  name: 'payment_client_requests_total',
  help: 'Total de chamadas HTTP feitas ao servico Payment',
  labelNames: ['status'],
});

// Métricas obrigatórias da Fase 2 (Sagas)
const sagaTransactionsInitiatedTotal = new client.Counter({
  name: 'saga_transactions_initiated_total',
  help: 'Total de fluxos de checkout (Sagas) iniciados',
});

const sagaTransactionsSuccessTotal = new client.Counter({
  name: 'saga_transactions_success_total',
  help: 'Total de Sagas concluidas com sucesso',
});

const sagaTransactionsAbortedTotal = new client.Counter({
  name: 'saga_transactions_aborted_total',
  help: 'Total de Sagas abortadas/falhadas',
});

const sagaCompensationsExecutedTotal = new client.Counter({
  name: 'saga_compensations_executed_total',
  help: 'Total de transacoes compensatorias executadas',
  labelNames: ['outcome'],
});

// Inicializar labels para aparecerem no /metrics desde o arranque
sagaCompensationsExecutedTotal.inc({ outcome: 'success' }, 0);
sagaCompensationsExecutedTotal.inc({ outcome: 'failed' }, 0);

// ============================================================================
// CONFIGURAÇÃO DO CIRCUIT BREAKER & RETRY COM JITTER (PAYMENT)
// ============================================================================
const CB_STATE = {
  CLOSED: 0,
  OPEN: 1,
  HALF_OPEN: 2,
};

const cbConfig = {
  failureThreshold: parseInt(process.env.CB_FAILURE_THRESHOLD || '5', 10),
  resetTimeoutMs: parseInt(process.env.CB_RESET_TIMEOUT_MS || '10000', 10),
  requestTimeoutMs: parseInt(process.env.PAYMENT_TIMEOUT_MS || '2000', 10),
  maxRetries: parseInt(process.env.PAYMENT_MAX_RETRIES || '2', 10),
  baseDelayMs: parseInt(process.env.PAYMENT_RETRY_BASE_MS || '100', 10),
};

let cbState = CB_STATE.CLOSED;
let consecutiveFailures = 0;
let nextAttemptTime = 0;
let halfOpenProbeInFlight = false;

circuitBreakerStateGauge.set(cbState);

function setCircuitState(newState) {
  if (cbState !== newState) {
    console.log(`[CircuitBreaker] Transição de estado: ${cbState} -> ${newState}`);
    cbState = newState;
    circuitBreakerStateGauge.set(cbState);
  }
}

function createCircuitOpenError() {
  circuitBreakerFallbacksTotal.inc();
  const err = new Error('CIRCUIT_OPEN');
  err.isCircuitOpen = true;
  return err;
}

function sleepWithJitter(attempt) {
  const expBackoff = cbConfig.baseDelayMs * Math.pow(2, attempt);
  const jitter = Math.floor(Math.random() * expBackoff);
  return new Promise((resolve) => setTimeout(resolve, jitter));
}

async function singlePaymentRequest(payload) {
  const controller = new AbortController();
  const timeoutId = setTimeout(() => controller.abort(), cbConfig.requestTimeoutMs);

  try {
    const response = await fetch(`${PAYMENT_URL}/payments`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(payload),
      signal: controller.signal,
    });

    clearTimeout(timeoutId);

    if (response.ok) {
      paymentClientRequestsTotal.inc({ status: '2xx' });
      return await response.json();
    } else {
      paymentClientRequestsTotal.inc({ status: String(response.status) });
      throw new Error(`Payment HTTP ${response.status}`);
    }
  } catch (err) {
    clearTimeout(timeoutId);
    if (err.name === 'AbortError') {
      paymentClientRequestsTotal.inc({ status: 'timeout' });
      throw new Error('Payment timeout');
    }
    if (!err.message.startsWith('Payment HTTP')) {
      paymentClientRequestsTotal.inc({ status: '500' });
    }
    throw err;
  }
}

async function processPaymentWithResilience(payload) {
  if (cbState === CB_STATE.OPEN) {
    if (Date.now() >= nextAttemptTime) {
      setCircuitState(CB_STATE.HALF_OPEN);
      halfOpenProbeInFlight = false;
    } else {
      throw createCircuitOpenError();
    }
  }

  let isProbeRequest = false;
  if (cbState === CB_STATE.HALF_OPEN) {
    if (halfOpenProbeInFlight) {
      throw createCircuitOpenError();
    }
    halfOpenProbeInFlight = true;
    isProbeRequest = true;
  }

  const attemptsAllowed = isProbeRequest ? 1 : cbConfig.maxRetries + 1;
  let lastError;

  for (let attempt = 0; attempt < attemptsAllowed; attempt++) {
    if (cbState === CB_STATE.OPEN) {
      if (isProbeRequest) halfOpenProbeInFlight = false;
      throw createCircuitOpenError();
    }

    try {
      const result = await singlePaymentRequest(payload);
      consecutiveFailures = 0;
      if (isProbeRequest || cbState === CB_STATE.HALF_OPEN) {
        halfOpenProbeInFlight = false;
        setCircuitState(CB_STATE.CLOSED);
      }
      return result;
    } catch (err) {
      lastError = err;
      if (attempt < attemptsAllowed - 1 && cbState === CB_STATE.CLOSED) {
        await sleepWithJitter(attempt);
      }
    }
  }

  if (isProbeRequest) {
    halfOpenProbeInFlight = false;
  }
  if (cbState === CB_STATE.OPEN) {
    throw createCircuitOpenError();
  }

  consecutiveFailures++;

  if (cbState === CB_STATE.HALF_OPEN || consecutiveFailures >= cbConfig.failureThreshold) {
    setCircuitState(CB_STATE.OPEN);
    nextAttemptTime = Date.now() + cbConfig.resetTimeoutMs;
    throw createCircuitOpenError();
  }

  throw lastError;
}

// ============================================================================
// PASSOS DA SAGA: INVENTORY (RESERVE & RELEASE COMPENSATÓRIO)
// ============================================================================
const INVENTORY_TIMEOUT_MS = parseInt(process.env.INVENTORY_TIMEOUT_MS || '3000', 10);

async function reserveInventory({ event_id, quantity, order_id }) {
  const controller = new AbortController();
  const timeoutId = setTimeout(() => controller.abort(), INVENTORY_TIMEOUT_MS);

  try {
    const response = await fetch(`${INVENTORY_URL}/inventory/reserve`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ event_id, quantity, order_id }),
      signal: controller.signal,
    });
    clearTimeout(timeoutId);

    const data = await response.json().catch(() => ({}));
    if (!response.ok) {
      const err = new Error(data.error || `Inventory reserve failed (${response.status})`);
      err.status = response.status;
      throw err;
    }
    return data;
  } catch (err) {
    clearTimeout(timeoutId);
    throw err;
  }
}

async function releaseInventoryCompensation({ event_id, quantity, order_id }) {
  const maxCompensationAttempts = 3;

  for (let attempt = 0; attempt < maxCompensationAttempts; attempt++) {
    const controller = new AbortController();
    const timeoutId = setTimeout(() => controller.abort(), INVENTORY_TIMEOUT_MS);

    try {
      const response = await fetch(`${INVENTORY_URL}/inventory/release`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ event_id, quantity, order_id }),
        signal: controller.signal,
      });
      clearTimeout(timeoutId);

      if (response.ok) {
        sagaCompensationsExecutedTotal.inc({ outcome: 'success' });
        return true;
      }
    } catch (err) {
      clearTimeout(timeoutId);
      console.error(`[Saga] Tentativa ${attempt + 1} de compensação falhou para order_id=${order_id}:`, err.message);
    }

    if (attempt < maxCompensationAttempts - 1) {
      await sleepWithJitter(attempt);
    }
  }

  sagaCompensationsExecutedTotal.inc({ outcome: 'failed' });
  console.error(`[Saga] CRÍTICO: Falha definitiva na compensação para order_id=${order_id}`);
  return false;
}

// ============================================================================
// BASE DE DADOS EM MEMÓRIA E RABBITMQ
// ============================================================================
const ordersDb = new Map();
let currentOrderId = 1;
let rabbitChannel = null;
let rabbitConnection = null;
let rabbitReconnectTimer = null;

function scheduleRabbitReconnect() {
  if (rabbitReconnectTimer) return;
  rabbitReconnectTimer = setTimeout(() => {
    rabbitReconnectTimer = null;
    connectRabbitMQ();
  }, 3000);
}

async function connectRabbitMQ() {
  try {
    const connection = await amqp.connect(RABBITMQ_URL);
    rabbitConnection = connection;

    connection.on('error', (err) => {
      console.error('Order: Erro na conexão RabbitMQ:', err.message);
    });
    connection.on('close', () => {
      console.warn('Order: Conexão RabbitMQ fechada. A agendar reconexão...');
      if (rabbitConnection === connection) {
        rabbitConnection = null;
        rabbitChannel = null;
        scheduleRabbitReconnect();
      }
    });

    const channel = await connection.createChannel();
    channel.on('error', (err) => {
      console.error('Order: Erro no canal RabbitMQ:', err.message);
    });
    channel.on('close', () => {
      console.warn('Order: Canal RabbitMQ fechado.');
      if (rabbitChannel === channel) {
        rabbitChannel = null;
      }
    });

    await channel.assertExchange(EXCHANGE_NAME, 'fanout', { durable: true });
    await channel.assertQueue(QUEUE_NAME, { durable: true });
    await channel.bindQueue(QUEUE_NAME, EXCHANGE_NAME, '');
    rabbitChannel = channel;
    console.log('Order: Conectado ao RabbitMQ (orders.exchange)');
  } catch (err) {
    console.error('Order: Erro a conectar ao RabbitMQ, tentando em 3s...', err.message);
    rabbitChannel = null;
    scheduleRabbitReconnect();
  }
}
connectRabbitMQ();

// ============================================================================
// ENDPOINTS HTTP (ORQUESTRADOR DA SAGA)
// ============================================================================
app.post('/orders', async (req, res) => {
  const { customer_id, event_id, total_amount, quantity, email } = req.body;

  // Validação do limite de bilhetes por compra (RF2: max 4)
  if (quantity && quantity > 4) {
    return res.status(400).json({ error: 'Limite maximo de 4 bilhetes por compra excedido.' });
  }

  const orderId = currentOrderId++;
  const order = {
    id: orderId,
    customer_id: customer_id || 1,
    event_id: event_id || 101,
    created_at: new Date().toISOString(),
    total_amount: total_amount || 0.0,
    quantity: quantity || 1,
    status: 'PENDING',
  };

  ordersDb.set(orderId, order);
  sagaTransactionsInitiatedTotal.inc();

  let inventoryReserved = false;
  let cbStateBeforePayment = cbState;

  try {
    // PASSO 1: Reservar stock no Inventory
    await reserveInventory({
      event_id: order.event_id,
      quantity: order.quantity,
      order_id: order.id,
    });
    inventoryReserved = true;

    // PASSO 2: Processar pagamento (com Circuit Breaker + Retry com Jitter)
    cbStateBeforePayment = cbState;
    await processPaymentWithResilience({
      order_id: order.id,
      amount: order.total_amount,
    });

    // PASSO 3: Confirmar encomenda e publicar OrderCreated
    order.status = 'CONFIRMED';
    ordersDb.set(orderId, order);
    ordersInitiatedTotal.inc({ status: 'CONFIRMED' });
    sagaTransactionsSuccessTotal.inc();

    const messagePayload = {
      event: 'OrderCreated',
      order_id: order.id,
      customer_id: order.customer_id,
      email: email || `customer_${order.customer_id}@ticketmei.com`,
      total_amount: order.total_amount,
    };

    if (rabbitChannel) {
      try {
        rabbitChannel.publish(
          EXCHANGE_NAME,
          '',
          Buffer.from(JSON.stringify(messagePayload)),
          { persistent: true }
        );
      } catch (mqErr) {
        console.error('Order: Falha ao publicar OrderCreated no RabbitMQ:', mqErr.message);
      }
    } else {
      console.warn('Order: Canal RabbitMQ indisponivel no momento.');
    }

    return res.status(201).json({
      message: 'Encomenda confirmada com sucesso.',
      order,
    });
  } catch (error) {
    // Se o stock já tinha sido reservado e o Payment falhou -> COMPENSAR
    if (inventoryReserved) {
      await releaseInventoryCompensation({
        event_id: order.event_id,
        quantity: order.quantity,
        order_id: order.id,
      });
    }

    order.status = 'FAILED';
    ordersDb.set(orderId, order);
    ordersInitiatedTotal.inc({ status: 'FAILED' });
    sagaTransactionsAbortedTotal.inc();

    // Falha logo no Passo 1 (Inventory sem stock)
    if (!inventoryReserved) {
      const statusCode = error.status === 404 || error.status === 400 || error.status === 409 ? error.status : 409;
      console.log(
        `[Saga] Abortada (Passo 1 - Inventory): order_id=${order.id}, event_id=${order.event_id}, HTTP=${statusCode}, motivo="${error.message}"`
      );
      return res.status(statusCode).json({
        error: error.message || 'Stock insuficiente para o evento.',
        order,
      });
    }

    // Falha no Passo 2 por Circuit Breaker OPEN (compensação já executada)
    if (error.isCircuitOpen) {
      const origem = cbStateBeforePayment === CB_STATE.HALF_OPEN ? 'HALF-OPEN -> OPEN' : 'OPEN';
      console.log(
        `[Saga] Abortada e Compensada (Passo 2 - Circuit Breaker ${origem}): order_id=${order.id}, event_id=${order.event_id}`
      );
      return res.status(503).json({
        error: 'Payment system unavailable, try again later',
      });
    }

    // Falha pontual no Passo 2 (compensação já executada)
    console.log(
      `[Saga] Abortada e Compensada (Passo 2 - Payment falhou): order_id=${order.id}, event_id=${order.event_id}, motivo="${error.message}"`
    );
    return res.status(502).json({
      error: 'Falha ao processar pagamento. Reserva de bilhetes revertida.',
      order,
    });
  }
});

app.get('/orders/:id', (req, res) => {
  const id = parseInt(req.params.id, 10);
  const order = ordersDb.get(id);

  if (!order) {
    return res.status(404).json({ error: 'Order nao encontrada.' });
  }

  return res.json(order);
});

app.get('/metrics', async (req, res) => {
  res.set('Content-Type', client.register.contentType);
  res.end(await client.register.metrics());
});

app.listen(PORT, () => {
  console.log(`Order Service a   correr na porta ${PORT}`);
});