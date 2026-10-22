// Навантажувальний тест Account Service. Один сценарій за запуск:
//   k6 run -e SCENARIO=readById   -e MAX_RATE=2000 perf/k6-accounts.js
//   k6 run -e SCENARIO=readByIdHot  -e MAX_RATE=500  perf/k6-accounts.js
//   k6 run -e SCENARIO=listFilter -e MAX_RATE=800  perf/k6-accounts.js
//   k6 run -e SCENARIO=deepPage   -e MAX_RATE=100  perf/k6-accounts.js
//   k6 run -e SCENARIO=create     -e MAX_RATE=500  perf/k6-accounts.js
// Експорт: додайте --summary-export=perf/result-<scenario>.json
import http from 'k6/http';
import { check } from 'k6';
import { uuidv4 } from 'https://jslib.k6.io/k6-utils/1.4.0/index.js';

const BASE = __ENV.BASE_URL || 'http://localhost:8080';
const SCENARIO = __ENV.SCENARIO || 'readByIdHot';
const MAX_RATE = parseInt(__ENV.MAX_RATE || '500');

// Цільові p95 (мс). NFR-03: створення <= 300 мс.
const P95 = { readById: 100, readByIdHot: 100, listFilter: 300, deepPage: 1000, create: 300 };

// ramping-arrival-rate задає кількість запитів за секунду незалежно від швидкості відповідей
// (відкрита модель): при деградації сервера latency чесно зростає, а не «підлаштовується»
// під сервер, як у closed-моделі з фіксованими VU (coordinated omission).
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
        { target: Math.round(MAX_RATE * 0.1), duration: '30s' }, // прогрів JIT, пулу, кешів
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

// Реальні id та власники з наповненої БД (perf/01_seed.sql).
export function setup() {
  const res = http.get(`${BASE}/api/v1/accounts?size=100&sort=createdAt,desc`);

  if (res.status !== 200) throw new Error(`setup failed: ${res.status} ${res.body}`);

  const items = res.json('content');

  if (!items || items.length === 0) throw new Error('No accounts found. Run perf/01_seed.sql first.');

  return { ids: items.map((a) => a.id), owners: items.map((a) => a.ownerId), hotId: items[0].id,};
}

const pick = (arr) => arr[Math.floor(Math.random() * arr.length)];

export function readById(data) {
  const r = http.get(`${BASE}/api/v1/accounts/${pick(data.ids)}`, { tags: { name: 'GET /accounts/{id}' } });
  check(r, { 'status 200': (x) => x.status === 200 });
}

export function listFilter(data) {
  const url = `${BASE}/api/v1/accounts?ownerId=${pick(data.owners)}&status=ACTIVE&size=20&sort=createdAt,desc`;
  const r = http.get(url, { tags: { name: 'GET /accounts?filter' } });
  check(r, { 'status 200': (x) => x.status === 200 });
}

// page=20000 при size=20 -> OFFSET 400 000
export function deepPage() {
  const r = http.get(`${BASE}/api/v1/accounts?status=ACTIVE&page=20000&size=20&sort=createdAt,desc`,
    { tags: { name: 'GET /accounts?deep' } });
  check(r, { 'status 200': (x) => x.status === 200 });
}

export function create() {
  const body = JSON.stringify({ ownerId: uuidv4(), currency: 'UAH', name: `perf-${Date.now()}` });
  const r = http.post(`${BASE}/api/v1/accounts`, body,
    { headers: { 'Content-Type': 'application/json' }, tags: { name: 'POST /accounts' } });
  check(r, { 'status 201': (x) => x.status === 201 });
}

export function readByIdHot(data) {
  const r = http.get(`${BASE}/api/v1/accounts/${data.hotId}`,
      { tags: { name: 'GET /accounts/{id} hot-cache' } });
  check(r, {'hot-cache status 200': (x) => x.status === 200,});
}