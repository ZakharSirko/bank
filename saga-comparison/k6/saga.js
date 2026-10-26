// Навантаження для порівняння версій саги (запускає saga-comparison/run_experiments.py у мережі compose).
// Змінні: VERSION (v1|v2|v3), RATE (переказів/с), DURATION, NAME, FUNDS_FAIL (частка переказів з порожнього рахунку),
// MODE (uniform|mixed), NEW_SHARE, NEW_AMOUNT (лише mixed).
// Рахунки (створені драйвером) - /data/accounts.json: { sources: [...], empty: "...", destinations: [...] }; кількість
// відправників задає драйвер (SOURCES), відправник обирається рівномірно.
// Частку відмов антифроду задає драйвер через чорний список отримувачів (призначення обирається рівномірно).
import exec from 'k6/execution';
import http from 'k6/http';
import { Counter, Rate, Trend } from 'k6/metrics';

const GW = __ENV.GW || 'http://api-gateway:8088';
const KC = __ENV.KC || 'http://keycloak:8080/realms/bank/protocol/openid-connect/token';
const VERSION = __ENV.VERSION || 'v1';
const RATE = Number(__ENV.RATE || 10);
const DURATION = __ENV.DURATION || '60s';
const NAME = __ENV.NAME || 'run';
const FUNDS_FAIL = Number(__ENV.FUNDS_FAIL || 0);
// MODE=mixed: у кожному десятку ітерацій NEW_SHARE·10 «великих» переказів (NEW_AMOUNT) - кожен новому отримувачу з fresh
// (рахунок, що ще не отримував успішних переказів: кошик лишається new); решта - як uniform (1.00 відомим отримувачам)
const MODE = __ENV.MODE || 'uniform';
const NEW_PER_10 = Math.round(Number(__ENV.NEW_SHARE || 0) * 10);
const NEW_AMOUNT = Number(__ENV.NEW_AMOUNT || 15000);
const accounts = JSON.parse(open('/data/accounts.json'));

const accepted = new Counter('transfers_accepted');
const failed = new Counter('transfers_failed');
const failedShare = new Rate('transfers_failed_share');
const acceptMs = new Trend('transfer_accept_ms', true);

export const options = {
  scenarios: {
    transfers: {
      executor: 'constant-arrival-rate', rate: RATE, timeUnit: '1s', duration: DURATION,
      preAllocatedVUs: Math.max(20, RATE * 2), maxVUs: Math.max(100, RATE * 6),
    },
  },
  summaryTrendStats: ['avg', 'med', 'p(95)', 'p(99)', 'max'],
};

function uuid() {
  return 'xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx'.replace(/[xy]/g, c => {
    const r = Math.random() * 16 | 0;
    return (c === 'x' ? r : (r & 0x3 | 0x8)).toString(16);
  });
}

export function setup() {
  const res = http.post(KC, { grant_type: 'password', client_id: 'bank-cli', client_secret: 'bank-cli-dev-secret',
    username: 'client1', password: 'client1' });
  return { token: res.json('access_token') };
}

export default function (data) {
  const source = Math.random() < FUNDS_FAIL ? accounts.empty
    : accounts.sources[Math.floor(Math.random() * accounts.sources.length)];
  let destination = accounts.destinations[Math.floor(Math.random() * accounts.destinations.length)];
  let amount = 1.00;
  const i = exec.scenario.iterationInTest;
  if (MODE === 'mixed' && i % 10 < NEW_PER_10) {
    destination = accounts.fresh[(Math.floor(i / 10) * NEW_PER_10 + i % 10) % accounts.fresh.length];
    amount = NEW_AMOUNT;
  }
  const res = http.post(`${GW}/api/${VERSION}/transfers`,
    JSON.stringify({ sourceAccountId: source, destinationAccountId: destination, amount: { value: amount, currency: 'UAH' } }),
    { headers: { Authorization: `Bearer ${data.token}`, 'Content-Type': 'application/json', 'Idempotency-Key': uuid() },
      tags: { name: 'POST transfers' } });
  const ok = res.status === 202;
  if (ok) {
    accepted.add(1);
    acceptMs.add(res.timings.duration);
  } else {
    failed.add(1);
  }
  failedShare.add(!ok);
}

export function handleSummary(data) {
  const m = data.metrics;
  const v = (name, stat) => (m[name] && m[name].values[stat] !== undefined ? m[name].values[stat] : null);
  const result = {
    name: NAME, version: VERSION, rate: RATE, duration: DURATION, fundsFail: FUNDS_FAIL,
    sent: (v('transfers_accepted', 'count') || 0) + (v('transfers_failed', 'count') || 0),
    accepted: v('transfers_accepted', 'count') || 0,
    acceptedPerSecond: v('transfers_accepted', 'rate') || 0,
    failedShare: v('transfers_failed_share', 'rate') || 0,
    acceptMs: { avg: v('transfer_accept_ms', 'avg'), p50: v('transfer_accept_ms', 'med'),
      p95: v('transfer_accept_ms', 'p(95)'), p99: v('transfer_accept_ms', 'p(99)'), max: v('transfer_accept_ms', 'max') },
    droppedIterations: v('dropped_iterations', 'count') || 0,
  };
  return { [`/out/${NAME}.json`]: JSON.stringify(result, null, 2), stdout: JSON.stringify(result) + '\n' };
}
