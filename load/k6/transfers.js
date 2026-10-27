// Load on transfer creation through the API gateway (k6).
// Runs inside the compose network (see load/README.md):
//   docker run --rm --network <project>_default -v ./load/k6:/scripts -v ./load/results:/out grafana/k6:0.54.0 \
//     run -e RATE=10 -e NAME=default-limits /scripts/transfers.js
// Variables: GW, KC: gateway and Keycloak addresses; RATE: transfers per second; READ_RATE: account reads per second;
// DURATION: duration; NAME: run name (results file /out/<NAME>.json).
import http from 'k6/http';
import { check } from 'k6';
import { Counter, Rate, Trend } from 'k6/metrics';

const GW = __ENV.GW || 'http://api-gateway:8088';
const KC = __ENV.KC || 'http://keycloak:8080/realms/bank/protocol/openid-connect/token';
const RATE = Number(__ENV.RATE || 10);
const READ_RATE = Number(__ENV.READ_RATE || 20);
const DURATION = __ENV.DURATION || '60s';
const NAME = __ENV.NAME || 'run';

const accepted = new Counter('transfers_accepted');      // 202
const limited = new Counter('transfers_rate_limited');   // 429
const failed = new Counter('transfers_failed');          // other statuses
const limitedShare = new Rate('transfers_429_share');
const acceptLatency = new Trend('transfer_accept_ms', true);

export const options = {
  scenarios: {
    transfers: {
      executor: 'constant-arrival-rate', rate: RATE, timeUnit: '1s', duration: DURATION,
      preAllocatedVUs: Math.max(10, RATE * 2), maxVUs: Math.max(50, RATE * 5), exec: 'transfer',
    },
    reads: {
      executor: 'constant-arrival-rate', rate: READ_RATE, timeUnit: '1s', duration: DURATION,
      preAllocatedVUs: 10, maxVUs: 50, exec: 'read',
    },
  },
  thresholds: {
    // not a pass/fail limit of the system but a regression signal: accepting a transfer is fast
    transfer_accept_ms: ['p(95)<1000'],
    'http_req_duration{scenario:reads}': ['p(95)<500'],
  },
  summaryTrendStats: ['avg', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
};

function token(user) {
  const res = http.post(KC, { grant_type: 'password', client_id: 'bank-cli', client_secret: 'bank-cli-dev-secret',
    username: user, password: user });
  return res.json('access_token');
}

function uuid() {
  return 'xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx'.replace(/[xy]/g, placeholder => {
    const nibble = Math.random() * 16 | 0;
    return (placeholder === 'x' ? nibble : (nibble & 0x3 | 0x8)).toString(16);
  });
}

function json(tokenValue, extra = {}) {
  return { headers: Object.assign({ Authorization: `Bearer ${tokenValue}`, 'Content-Type': 'application/json' }, extra) };
}

export function setup() {
  const tokens = { client1: token('client1'), client2: token('client2'), operator: token('operator') };
  const owners = { client1: '11111111-1111-1111-1111-111111111111', client2: '22222222-2222-2222-2222-222222222222' };
  const accounts = {};
  for (const user of ['client1', 'client2']) {
    const response = http.post(`${GW}/api/v1/accounts`, JSON.stringify({ ownerId: owners[user], currency: 'UAH', name: `k6 ${user}` }),
      json(tokens[user]));
    accounts[user] = response.json('id');
    // deposit through the API (operator), idempotent by key
    http.post(`${GW}/api/v1/accounts/${accounts[user]}/deposits`,
      JSON.stringify({ amount: 1000000, currency: 'UAH', comment: 'k6 load test' }),
      json(tokens.operator, { 'Idempotency-Key': uuid() }));
  }
  return { tokens, accounts };
}

export function transfer(data) {
  const fromClient1 = Math.random() < 0.5;
  const user = fromClient1 ? 'client1' : 'client2';
  const source = data.accounts[user];
  const destination = data.accounts[fromClient1 ? 'client2' : 'client1'];
  const res = http.post(`${GW}/api/v1/transfers`,
    JSON.stringify({ sourceAccountId: source, destinationAccountId: destination, amount: { value: 1.00, currency: 'UAH' } }),
    Object.assign(json(data.tokens[user], { 'Idempotency-Key': uuid() }), { tags: { name: 'POST /api/v1/transfers' } }));
  if (res.status === 202) {
    accepted.add(1);
    acceptLatency.add(res.timings.duration);
  } else if (res.status === 429) {
    limited.add(1);
  } else {
    failed.add(1);
  }
  limitedShare.add(res.status === 429);
  check(res, { 'accepted or rate-limited': response => response.status === 202 || response.status === 429 });
}

export function read(data) {
  const user = Math.random() < 0.5 ? 'client1' : 'client2';
  const res = http.get(`${GW}/api/v1/accounts/${data.accounts[user]}`,
    Object.assign(json(data.tokens[user]), { tags: { name: 'GET /api/v1/accounts/{id}' } }));
  check(res, { 'read 200': response => response.status === 200 });
}

export function handleSummary(data) {
  const metrics = data.metrics;
  const value = (name, stat) => (metrics[name] && metrics[name].values[stat] !== undefined ? metrics[name].values[stat] : 0);
  const result = {
    name: NAME, rate: RATE, readRate: READ_RATE, duration: DURATION,
    transfers: {
      sent: value('transfers_accepted', 'count') + value('transfers_rate_limited', 'count') + value('transfers_failed', 'count'),
      accepted: value('transfers_accepted', 'count'),
      acceptedPerSecond: value('transfers_accepted', 'rate'),
      rateLimited: value('transfers_rate_limited', 'count'),
      share429: value('transfers_429_share', 'rate'),
      failed: value('transfers_failed', 'count'),
      acceptMs: { avg: value('transfer_accept_ms', 'avg'), p95: value('transfer_accept_ms', 'p(95)'), max: value('transfer_accept_ms', 'max') },
    },
    http: {
      requestsPerSecond: value('http_reqs', 'rate'),
      p95ms: value('http_req_duration', 'p(95)'),
      failedShare: value('http_req_failed', 'rate'),
    },
  };
  return {
    [`/out/${NAME}.json`]: JSON.stringify(result, null, 2),
    stdout: `\n${NAME}: ${JSON.stringify(result, null, 2)}\n`,
  };
}
