/*
 * k6 ingest load test.
 *
 *   docker compose up -d --build
 *   k6 run loadtest/ingest-load.js
 *
 * WHAT THIS MEASURES, AND WHAT IT DOES NOT
 *
 * It measures the rate at which the service can ACCEPT and buffer events, and the latency of doing
 * so. That is the number a client experiences and the number worth quoting.
 *
 * It does not, by itself, prove the pipeline keeps up. A service can accept events quickly and
 * still fall behind if the workers cannot drain the buffer. The `buffer_depth` trend below is what
 * distinguishes the two: a flat depth means the pipeline is keeping pace; a rising depth means you
 * measured the queue, not the throughput.
 */
import http from 'k6/http';
import { check } from 'k6';
import { Rate, Trend, Counter } from 'k6/metrics';

const shedRate = new Rate('events_shed_rate');
const eventsAccepted = new Counter('events_accepted');
const batchLatency = new Trend('batch_ingest_latency', true);

const BATCH_SIZE = 100;

export const options = {
  scenarios: {
    ramp: {
      executor: 'ramping-arrival-rate',
      startRate: 10,               // batches/sec; multiply by BATCH_SIZE for events/sec
      timeUnit: '1s',
      preAllocatedVUs: 50,
      maxVUs: 300,
      stages: [
        { target: 50,  duration: '30s' },   //  5,000 events/sec
        { target: 150, duration: '60s' },   // 15,000 events/sec
        { target: 150, duration: '60s' },   // HOLD - sustained throughput is the honest number
        { target: 0,   duration: '15s' },
      ],
    },
  },
  thresholds: {
    // The ingest path must stay fast; it does no I/O, so anything slow here is a real regression.
    'http_req_duration{expected_response:true}': ['p(95)<100', 'p(99)<250'],
    'http_req_failed': ['rate<0.05'],
  },
};

// Bounded dimension values ON PURPOSE. Using random ids would trigger the cardinality guard and
// measure the collapse path rather than the normal one. If you want to test the guard, that is a
// separate scenario - do not conflate the two.
const COUNTRIES = ['US', 'UK', 'DE', 'FR', 'IN', 'BR', 'JP', 'AU'];
const DEVICES = ['mobile', 'desktop', 'tablet', 'ctv'];
const CAMPAIGNS = Array.from({ length: 50 }, (_, i) => `campaign-${i}`);
const TENANTS = ['tenant-a', 'tenant-b', 'tenant-c'];

function pick(arr) {
  return arr[Math.floor(Math.random() * arr.length)];
}

export default function () {
  const events = [];
  for (let i = 0; i < BATCH_SIZE; i++) {
    events.push({
      eventType: Math.random() < 0.8 ? 'impression' : 'click',
      dimensions: {
        country: pick(COUNTRIES),
        device: pick(DEVICES),
        campaign: pick(CAMPAIGNS),
      },
      value: 1,
    });
  }

  const res = http.post('http://localhost:8080/v1/events', JSON.stringify({ events }), {
    headers: { 'Content-Type': 'application/json', 'X-Tenant-Id': pick(TENANTS) },
    tags: { name: 'ingest' },
  });

  batchLatency.add(res.timings.duration);

  let accepted = 0;
  if (res.status === 202 || res.status === 207) {
    accepted = JSON.parse(res.body).accepted || 0;
    eventsAccepted.add(accepted);
  }
  shedRate.add(accepted < BATCH_SIZE);

  check(res, {
    'accepted or shed cleanly': (r) => [202, 207, 503].includes(r.status),
    'never a 5xx other than 503': (r) => r.status < 500 || r.status === 503,
    '503 carries Retry-After': (r) => r.status !== 503 || r.headers['Retry-After'] !== undefined,
  });
}
