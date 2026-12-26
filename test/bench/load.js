// k6 script of the benchmarks. All settings come from the environment, see k6.go.
import http from 'k6/http';

const targets = __ENV.TARGETS.split(',');
const method = __ENV.METHOD;
const body = method === 'GET' ? null : '{"amount":10,"currency":"eur","customer":"c-1"}';
const load = __ENV.RATE
  ? {
      executor: 'constant-arrival-rate',
      rate: Number(__ENV.RATE),
      timeUnit: '1s',
      preAllocatedVUs: 50,
      maxVUs: 500,
    }
  : { executor: 'constant-vus', vus: Number(__ENV.VUS) };

export const options = {
  discardResponseBodies: true,
  summaryTrendStats: ['avg', 'med', 'p(99)', 'max'],
  scenarios: { load: { ...load, duration: __ENV.DURATION, gracefulStop: '15s' } },
};

export default function () {
  const headers = { 'Content-Type': 'application/json' };
  if (__ENV.KEY_PREFIX) {
    headers['Idempotency-Key'] = `${__ENV.KEY_PREFIX}-${__VU}-${__ITER}`;
  }
  const target = targets[(__VU + __ITER) % targets.length];
  http.request(method, target, body, { headers, timeout: '12s', tags: { name: 'load' } });
}

export function handleSummary(data) {
  return { [__ENV.SUMMARY]: JSON.stringify(data.metrics) };
}
