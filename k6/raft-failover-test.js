import http from 'k6/http';
import { check, sleep } from 'k6';
import { Counter, Rate, Trend } from 'k6/metrics';

// Métricas personalizadas para analisar o impacto do failover Raft
const reserveSuccessTotal = new Counter('raft_reserve_success_total');
const reserveConflictTotal = new Counter('raft_reserve_out_of_stock_total');
const reserveErrorTotal = new Counter('raft_reserve_transient_errors_total');
const reserveErrorRate = new Rate('raft_reserve_error_rate');
const reserveLatencyMs = new Trend('raft_reserve_latency_ms');

const INVENTORY_URL = __ENV.INVENTORY_URL || 'http://host.docker.internal:8005';
const EVENT_ID = parseInt(__ENV.EVENT_ID || '3001', 10);
const INITIAL_TICKETS = parseInt(__ENV.INITIAL_TICKETS || '50000', 10);
const DURATION = __ENV.DURATION || '45s';

export const options = {
  scenarios: {
    continuous_raft_reserves: {
      executor: 'constant-vus',
      vus: 100,
      duration: DURATION,
    },
  },
  thresholds: {
    raft_reserve_transient_errors_total: ['count >= 0'],
  },
};

export function setup() {
  const headers = { 'Content-Type': 'application/json' };

  // Inicializa o stock do evento no cluster Inventory
  const resStock = http.post(
    `${INVENTORY_URL}/inventory/stock`,
    JSON.stringify({
      event_id: EVENT_ID,
      total_tickets: INITIAL_TICKETS,
      available_tickets: INITIAL_TICKETS,
    }),
    { headers, timeout: '10s' }
  );

  check(resStock, {
    'Stock inicial configurado no Inventory': (r) => r.status === 200 || r.status === 201,
  });

  const resRaft = http.get(`${INVENTORY_URL}/raft/status`, { timeout: '5s' });
  if (resRaft.status === 200) {
    const st = JSON.parse(resRaft.body);
    console.log(`[Raft] Nó contactado: ${st.nodeId} (${st.role}) | Líder atual: ${st.leaderId} | Term: ${st.currentTerm}`);
  }

  console.log(
    `Evento ${EVENT_ID} inicializado com ${INITIAL_TICKETS} bilhetes. Duração do teste: ${DURATION}.`
  );
  console.log(
    `A meio do teste (~${Math.floor(parseInt(DURATION, 10) / 2)}s), identifica o pod líder (raft_is_leader == 1) e executa:`
  );
  console.log(`  kubectl delete pod <inventory-lider> -n <namespace>`);

  return { eventId: EVENT_ID, initialTickets: INITIAL_TICKETS };
}

export default function (data) {
  const payload = JSON.stringify({
    order_id: `${__VU}-${__ITER}-${Date.now()}`,
    event_id: data.eventId,
    quantity: 1,
  });

  const params = {
    headers: { 'Content-Type': 'application/json' },
    timeout: '5s',
  };

  const res = http.post(`${INVENTORY_URL}/inventory/reserve`, payload, params);
  reserveLatencyMs.add(res.timings.duration);

  if (res.status === 200 || res.status === 201) {
    reserveSuccessTotal.add(1);
    reserveErrorRate.add(false);
  } else if (res.status === 409) {
    reserveConflictTotal.add(1);
    reserveErrorRate.add(false);
  } else {
    // Erros temporários
    reserveErrorTotal.add(1);
    reserveErrorRate.add(true);
  }

  check(res, {
    'Reserva aceite (200/201) ou sem stock (409)': (r) => [200, 201, 409].includes(r.status),
  });

  // Pausa para simular fluxo contínuo sem saturar de imediato o proxy local
  sleep(0.05);
}

export function teardown(data) {
  console.log('\nA verificar consistência final do stock...');

  const resInv = http.get(`${INVENTORY_URL}/inventory/${data.eventId}`, { timeout: '10s' });
  if (resInv.status === 200) {
    const inv = JSON.parse(resInv.body);
    console.log(
      `Evento ${data.eventId}: Total=${inv.total_tickets} | Disponíveis=${inv.available_tickets} | Reservados=${
        inv.total_tickets - inv.available_tickets
      }`
    );

    check(inv, {
      'Sem overbooking (available_tickets >= 0)': (d) => d.available_tickets >= 0,
      'Sem venda acima do total (available_tickets <= total_tickets)': (d) =>
        d.available_tickets <= d.total_tickets,
    });
  } else {
    console.warn(`Falha ao consultar stock final: HTTP ${resInv.status}`);
  }

  const resRaft = http.get(`${INVENTORY_URL}/raft/status`, { timeout: '5s' });
  if (resRaft.status === 200) {
    const st = JSON.parse(resRaft.body);
    console.log(
      `[Raft pós-failover] Líder=${st.leaderId} | Term=${st.currentTerm} | commitIndex=${st.commitIndex} | lastApplied=${st.lastApplied}`
    );
  }
}