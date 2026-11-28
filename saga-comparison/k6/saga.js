// Load for the saga version comparison (started by saga-comparison/run_experiments.py inside the compose network).
// Variables: VERSION (v1|v2|v3), RATE (transfers/s), DURATION, NAME, FUNDS_FAIL (share of transfers from an empty account),
// MODE (uniform|mixed), NEW_SHARE, NEW_AMOUNT (mixed only).
// Accounts (created by the driver) in /data/accounts.json: { sources: [...], empty: "...", destinations: [...] }; the driver
// sets the number of senders (SOURCES), a sender is picked uniformly.
// The driver sets the fraud refusal share through the recipient blocklist (destinations are picked uniformly).
// Realistic profile (driver with CLIENTS > 1): accounts.json also has tokens (the owner token of each sender), destCdf
// (Zipf popularity of recipients), known (known recipients of each sender) with share knownShare, and amounts
// ([amount, share] of the RASS buckets). Big arrays are SharedArrays: one copy for all VUs.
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
// MODE=mixed: in every ten iterations NEW_SHARE*10 "large" transfers (NEW_AMOUNT), each to a new recipient from fresh
// (an account without successful incoming transfers, so the bucket stays new); the rest as uniform (1.00 to known recipients)
const MODE = __ENV.MODE || 'uniform';
const NEW_PER_10 = Math.round(Number(__ENV.NEW_SHARE || 0) * 10);
const NEW_AMOUNT = Number(__ENV.NEW_AMOUNT || 15000);
// bank-cli secret and client1 password of the stack (run_experiments.py passes the values of .env)
const CLI_CLIENT_SECRET = __ENV.CLI_CLIENT_SECRET || 'bank-cli-dev-secret';
const CLIENT1_PASSWORD = __ENV.CLIENT1_PASSWORD || 'client1';

const raw = () => JSON.parse(open('/data/accounts.json'));
const META = new SharedArray('meta', () => {
  const accounts = raw();
  return [{ empty: accounts.empty, emptyToken: accounts.emptyToken || null, knownShare: accounts.knownShare || 0, amounts: accounts.amounts || [],
    realistic: Array.isArray(accounts.tokens) && accounts.tokens.length > 0 }];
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
  return 'xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx'.replace(/[xy]/g, placeholder => {
    const nibble = Math.random() * 16 | 0;
    return (placeholder === 'x' ? nibble : (nibble & 0x3 | 0x8)).toString(16);
  });
}

export function setup() {
  if (META.realistic) {
    return { token: null };           // the owner token of each sender is in accounts.json
  }
  const res = http.post(KC, { grant_type: 'password', client_id: 'bank-cli', client_secret: CLI_CLIENT_SECRET,
    username: 'client1', password: CLIENT1_PASSWORD });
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
    const sourceIndex = Math.floor(Math.random() * SOURCES.length);
    source = SOURCES[sourceIndex];
    token = TOKENS[sourceIndex];
    if (Math.random() < FUNDS_FAIL) {
      source = META.empty;
      token = META.emptyToken;
    }
    if (KNOWN.length > 0 && Math.random() < META.knownShare) {
      const known = KNOWN[sourceIndex];
      destination = DESTINATIONS[known[Math.floor(Math.random() * known.length)]];
    } else if (DEST_CDF.length > 0) {
      destination = DESTINATIONS[lowerBound(DEST_CDF, Math.random())];
    } else {
      destination = DESTINATIONS[Math.floor(Math.random() * DESTINATIONS.length)];
    }
    amount = pickAmount(META.amounts);
  }
  const iteration = exec.scenario.iterationInTest;
  if (MODE === 'mixed' && iteration % 10 < NEW_PER_10) {
    destination = FRESH[(Math.floor(iteration / 10) * NEW_PER_10 + iteration % 10) % FRESH.length];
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

/** First index where cdf[index] >= target (picks a rank from cumulative probabilities). */
function lowerBound(cdf, target) {
  let lo = 0;
  let hi = cdf.length - 1;
  while (lo < hi) {
    const mid = (lo + hi) >> 1;
    if (cdf[mid] < target) {
      lo = mid + 1;
    } else {
      hi = mid;
    }
  }
  return lo;
}

/** An amount by bucket shares [[amount, share], ...]; without them 1.00 (the previous profile). */
function pickAmount(mix) {
  if (mix.length === 0) {
    return 1.00;
  }
  let draw = Math.random();
  for (const [value, share] of mix) {
    if (draw < share) {
      return value;
    }
    draw -= share;
  }
  return mix[mix.length - 1][0];
}

export function handleSummary(data) {
  const metrics = data.metrics;
  const value = (name, stat) => (metrics[name] && metrics[name].values[stat] !== undefined ? metrics[name].values[stat] : null);
  const result = {
    name: NAME, version: VERSION, rate: RATE, duration: DURATION, fundsFail: FUNDS_FAIL,
    sent: (value('transfers_accepted', 'count') || 0) + (value('transfers_failed', 'count') || 0),
    accepted: value('transfers_accepted', 'count') || 0,
    acceptedPerSecond: value('transfers_accepted', 'rate') || 0,
    failedShare: value('transfers_failed_share', 'rate') || 0,
    acceptMs: { avg: value('transfer_accept_ms', 'avg'), p50: value('transfer_accept_ms', 'med'),
      p95: value('transfer_accept_ms', 'p(95)'), p99: value('transfer_accept_ms', 'p(99)'), max: value('transfer_accept_ms', 'max') },
    droppedIterations: value('dropped_iterations', 'count') || 0,
  };
  return { [`/out/${NAME}.json`]: JSON.stringify(result, null, 2), stdout: JSON.stringify(result) + '\n' };
}
