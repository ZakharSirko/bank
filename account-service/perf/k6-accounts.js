// Load test of account-service. One scenario per run:
//   k6 run -e SCENARIO=readById   -e MAX_RATE=2000 perf/k6-accounts.js
//   k6 run -e SCENARIO=readByIdHot  -e MAX_RATE=500  perf/k6-accounts.js
//   k6 run -e SCENARIO=listFilter -e MAX_RATE=800  perf/k6-accounts.js
//   k6 run -e SCENARIO=deepPage   -e MAX_RATE=100  perf/k6-accounts.js
//   k6 run -e SCENARIO=create     -e MAX_RATE=500  perf/k6-accounts.js
// Export: add --summary-export=perf/result-<scenario>.json
import http from 'k6/http';
import { check } from 'k6';
import { uuidv4 } from 'https://jslib.k6.io/k6-utils/1.4.0/index.js';

const BASE = __ENV.BASE_URL || 'http://localhost:8080';
const SCENARIO = __ENV.SCENARIO || 'readByIdHot';
const MAX_RATE = parseInt(__ENV.MAX_RATE || '500');

// Target p95 (ms). NFR-03: create <= 300 ms.
const P95 = { readById: 100, readByIdHot: 100, listFilter: 300, deepPage: 1000, create: 300 };

// ramping-arrival-rate sets requests per second regardless of response speed
// (open model): when the server degrades, latency honestly grows instead of adapting
// to the server as in a closed model with fixed VUs (coordinated omission).
export const options = {
  scenarios: {
    [SCENARIO]: {
      executor: 'ramping-arrival-rate',
      exec: SCENARIO,
      startRate: 10,
      timeUnit: '1s',
      preAllocatedVUs: 50,
      maxVUs: 1000,
      stages: [
        { target: Math.round(MAX_RATE * 0.1), duration: '30s' }, // warm up the JIT, pools and caches
        { target: Math.round(MAX_RATE * 0.25), duration: '30s' },
        { target: Math.round(MAX_RATE * 0.5), duration: '30s' },
        { target: Math.round(MAX_RATE * 0.75), duration: '30s' },
        { target: MAX_RATE, duration: '60s' },
        { target: 0, duration: '10s' },
      ],
    },
  },
  thresholds: {
    [`http_req_duration{scenario:${SCENARIO}}`]: [`p(95)<${P95[SCENARIO] || 300}`, 'p(99)<2000'],
    http_req_failed: ['rate<0.01'],
  },
  summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
};

// Real ids and owners from the seeded database (perf/01_seed.sql).
export function setup() {
  const res = http.get(`${BASE}/api/v1/accounts?size=100&sort=createdAt,desc`);

  if (res.status !== 200) throw new Error(`setup failed: ${res.status} ${res.body}`);

  const items = res.json('content');

  if (!items || items.length === 0) throw new Error('No accounts found. Run perf/01_seed.sql first.');

  return { ids: items.map((account) => account.id), owners: items.map((account) => account.ownerId), hotId: items[0].id,};
}

const pick = (arr) => arr[Math.floor(Math.random() * arr.length)];

export function readById(data) {
  const response = http.get(`${BASE}/api/v1/accounts/${pick(data.ids)}`, { tags: { name: 'GET /accounts/{id}' } });
  check(response, { 'status 200': (result) => result.status === 200 });
}

export function listFilter(data) {
  const url = `${BASE}/api/v1/accounts?ownerId=${pick(data.owners)}&status=ACTIVE&size=20&sort=createdAt,desc`;
  const response = http.get(url, { tags: { name: 'GET /accounts?filter' } });
  check(response, { 'status 200': (result) => result.status === 200 });
}

// page=20000 with size=20 -> OFFSET 400 000
export function deepPage() {
  const response = http.get(`${BASE}/api/v1/accounts?status=ACTIVE&page=20000&size=20&sort=createdAt,desc`,
    { tags: { name: 'GET /accounts?deep' } });
  check(response, { 'status 200': (result) => result.status === 200 });
}

export function create() {
  const body = JSON.stringify({ ownerId: uuidv4(), currency: 'UAH', name: `perf-${Date.now()}` });
  const response = http.post(`${BASE}/api/v1/accounts`, body,
    { headers: { 'Content-Type': 'application/json' }, tags: { name: 'POST /accounts' } });
  check(response, { 'status 201': (result) => result.status === 201 });
}

export function readByIdHot(data) {
  const response = http.get(`${BASE}/api/v1/accounts/${data.hotId}`,
      { tags: { name: 'GET /accounts/{id} hot-cache' } });
  check(response, {'hot-cache status 200': (result) => result.status === 200,});
}