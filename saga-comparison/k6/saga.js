// Навантаження для порівняння версій саги (запускає saga-comparison/run_experiments.py у мережі compose).
// Змінні: VERSION (v1|v2|v3), RATE (переказів/с), DURATION, NAME, FUNDS_FAIL (частка переказів з порожнього рахунку),
// MODE (uniform|mixed), NEW_SHARE, NEW_AMOUNT (лише mixed).
// Рахунки (створені драйвером) - /data/accounts.json: { sources: [...], empty: "...", destinations: [...] }; кількість
// відправників задає драйвер (SOURCES), відправник обирається рівномірно.
// Частку відмов антифроду задає драйвер через чорний список отримувачів (призначення обирається рівномірно).
// Реалістичний профіль (драйвер з CLIENTS > 1): у accounts.json ще tokens (токен власника кожного відправника), destCdf
// (Zipf-популярність отримувачів), known (відомі отримувачі кожного відправника) з часткою knownShare і amounts
// ([сума, частка] кошиків RASS). Великі масиви - SharedArray: одна копія на всі VU.
import exec from 'k6/execution';
import { SharedArray } from 'k6/data';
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

const raw = () => JSON.parse(open('/data/accounts.json'));
const META = new SharedArray('meta', () => {
  const a = raw();
  return [{ empty: a.empty, emptyToken: a.emptyToken || null, knownShare: a.knownShare || 0, amounts: a.amounts || [],
    realistic: Array.isArray(a.tokens) && a.tokens.length > 0 }];
})[0];
const SOURCES = new SharedArray('sources', () => raw().sources);
const TOKENS = new SharedArray('tokens', () => raw().tokens || []);
const DESTINATIONS = new SharedArray('destinations', () => raw().destinations);
const DEST_CDF = new SharedArray('destCdf', () => raw().destCdf || []);
const KNOWN = new SharedArray('known', () => raw().known || []);
const FRESH = new SharedArray('fresh', () => raw().fresh || []);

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
  if (META.realistic) {
    return { token: null };           // токен власника кожного відправника - у accounts.json
  }
  const res = http.post(KC, { grant_type: 'password', client_id: 'bank-cli', client_secret: 'bank-cli-dev-secret',
    username: 'client1', password: 'client1' });
  return { token: res.json('access_token') };
}

export default function (data) {
  let source;
  let token = data.token;
  let destination;
  let amount = 1.00;
  if (!META.realistic) {
    source = Math.random() < FUNDS_FAIL ? META.empty : SOURCES[Math.floor(Math.random() * SOURCES.length)];
    destination = DESTINATIONS[Math.floor(Math.random() * DESTINATIONS.length)];
  } else {
    const s = Math.floor(Math.random() * SOURCES.length);
    source = SOURCES[s];
    token = TOKENS[s];
    if (Math.random() < FUNDS_FAIL) {
      source = META.empty;
      token = META.emptyToken;
    }
    if (KNOWN.length > 0 && Math.random() < META.knownShare) {
      const known = KNOWN[s];
      destination = DESTINATIONS[known[Math.floor(Math.random() * known.length)]];
    } else if (DEST_CDF.length > 0) {
      destination = DESTINATIONS[lowerBound(DEST_CDF, Math.random())];
    } else {
      destination = DESTINATIONS[Math.floor(Math.random() * DESTINATIONS.length)];
    }
    amount = pickAmount(META.amounts);
  }
  const i = exec.scenario.iterationInTest;
  if (MODE === 'mixed' && i % 10 < NEW_PER_10) {
    destination = FRESH[(Math.floor(i / 10) * NEW_PER_10 + i % 10) % FRESH.length];
    amount = NEW_AMOUNT;
  }
  const res = http.post(`${GW}/api/${VERSION}/transfers`,
    JSON.stringify({ sourceAccountId: source, destinationAccountId: destination, amount: { value: amount, currency: 'UAH' } }),
    { headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json', 'Idempotency-Key': uuid() },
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

/** Перший індекс, де cdf[i] >= u (вибір рангу за кумулятивними ймовірностями). */
function lowerBound(cdf, u) {
  let lo = 0;
  let hi = cdf.length - 1;
  while (lo < hi) {
    const mid = (lo + hi) >> 1;
    if (cdf[mid] < u) {
      lo = mid + 1;
    } else {
      hi = mid;
    }
  }
  return lo;
}

/** Сума за частками кошиків [[сума, частка], ...]; без них - 1.00 (попередній профіль). */
function pickAmount(mix) {
  if (mix.length === 0) {
    return 1.00;
  }
  let u = Math.random();
  for (const [value, share] of mix) {
    if (u < share) {
      return value;
    }
    u -= share;
  }
  return mix[mix.length - 1][0];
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
