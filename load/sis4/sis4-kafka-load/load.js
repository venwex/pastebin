import http from 'k6/http';
import crypto from 'k6/crypto';
import { check } from 'k6';
import { Rate, Counter, Trend } from 'k6/metrics';

const getRate = Number(__ENV.GET_RPS || 500);
const createRate = Number(__ENV.CREATE_RPS || 500);
const base = 'http://app:8080/api/v1/pastes';
const stats = {};
for (const op of ['get', 'create']) stats[op] = {
  latency: new Trend(op + '_latency_ms', true),
  failures: new Rate(op + '_failed'),
  successes: new Counter(op + '_successful'),
};
function scenario(exec, rate) {
  return { executor: 'constant-arrival-rate', exec, rate, timeUnit: '1s',
    duration: __ENV.DURATION || '60s', preAllocatedVUs: 200, maxVUs: 200, gracefulStop: '10s' };
}
const readOnlyWarmup = __ENV.READ_ONLY_WARMUP === 'true';
export const options = {
  scenarios: readOnlyWarmup ? { get: scenario('readPaste', getRate) } : { get: scenario('readPaste', getRate), create: scenario('createPaste', createRate) },
  summaryTrendStats: ['avg', 'med', 'p(95)', 'p(99)', 'max'],
  thresholds: readOnlyWarmup ? {get_failed: ['rate==0'], 'dropped_iterations{scenario:get}': ['count==0']} : { get_failed: ['rate==0'], create_failed: ['rate==0'],
    'dropped_iterations{scenario:get}': ['count==0'],
    'dropped_iterations{scenario:create}': ['count==0'] },
};
export function readPaste() { run('get'); }
export function createPaste() { run('create'); }
function uuid() {
  const b = new Uint8Array(crypto.randomBytes(16));
  b[6] = (b[6] & 15) | 64;
  b[8] = (b[8] & 63) | 128;
  const h = Array.from(b, x => ('0' + x.toString(16)).slice(-2)).join('');
  return `${h.slice(0,8)}-${h.slice(8,12)}-${h.slice(12,16)}-${h.slice(16,20)}-${h.slice(20)}`;
}

function run(operation) {
  let response;
  let expectedContent;
  let code;
  if (operation === 'get') {
    // Uniform choice among 80,000 active seed rows: exclude multiples of 5.
    const n = Math.floor(Math.random() * 80000);
    const i = Math.floor(n / 4) * 5 + n % 4 + 1;
    code = 'S3' + ('000000' + i).slice(-6);
    expectedContent = '';
    for (let j = 1; j <= 32; j++) expectedContent += crypto.md5(`sis3-content-${i}-${j}`, 'hex');
    response = http.get(`${base}/${code}`, { timeout: '5s', tags: { name: 'GET /api/v1/pastes/:code' } });
  } else {
    const key = uuid();
    const content = Array.from({ length: 32 }, (_, j) => crypto.md5(`${key}-${j}`, 'hex')).join('');
    response = http.post(base, JSON.stringify({ content, visibility: 'public', expires_in: 3600 }), {
      headers: { 'Content-Type': 'application/json', 'Idempotency-Key': key },
      timeout: '5s', tags: { name: 'POST /api/v1/pastes' },
    });
  }
  let valid = false;
  try {
    const body = response.json();
    valid = operation === 'get'
      ? response.status === 200 && body.short_code === code && body.content === expectedContent && body.visibility === 'public'
      : response.status === 201 && /^[0-9A-Za-z]{8}$/.test(body.short_code) && typeof body.url === 'string' && body.url.endsWith('/' + body.short_code);
  } catch (_) { /* Invalid JSON is a failed operation. */ }
  check(valid, { 'expected status and data': value => value });
  stats[operation].latency.add(response.timings.duration);
  stats[operation].failures.add(!valid);
  if (valid) stats[operation].successes.add(1);
}

export function handleSummary(data) {
  const rows = (readOnlyWarmup ? ['get'] : ['get', 'create']).map(op => ({
    operation: op, repeat: __ENV.REPEAT, mode: __ENV.MODE, phase: __ENV.PHASE,
    requested_rps: op === 'get' ? getRate : createRate,
    duration: __ENV.DURATION || '60s',
    latency_ms: data.metrics[op + '_latency_ms']?.values,
    failed: data.metrics[op + '_failed']?.values,
    successful: data.metrics[op + '_successful']?.values,
    dropped: data.metrics['dropped_iterations{scenario:' + op + '}']?.values,
  }));
  const name = __ENV.PHASE || 'measurement';
  return { stdout: JSON.stringify(rows, null, 2) + '\n',
    [`/results/${name}-compact.json`]: JSON.stringify(rows, null, 2),
    [`/results/${name}-summary.json`]: JSON.stringify(data, null, 2) };
}
