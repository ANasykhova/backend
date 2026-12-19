import http from 'k6/http';
import { SharedArray } from 'k6/data';
import { Rate, Trend } from 'k6/metrics';

const ids = new SharedArray('items', () => JSON.parse(open('./items.json')));
const slow = new Rate('slo_slow');
const unavailable = new Rate('slo_unavailable');
const successful = new Trend('successful_ms', true);
export const options = {
  scenarios: {api: {executor: 'constant-arrival-rate', rate: Number(__ENV.RATE || 20),
    timeUnit: '1s', duration: __ENV.DURATION || '30s',
    preAllocatedVUs: Number(__ENV.VUS || 80), maxVUs: Number(__ENV.MAX_VUS || 400)}},
  summaryTrendStats: ['med', 'p(95)', 'p(99)'],
  thresholds: {slo_slow: ['rate<=0.01'], slo_unavailable: ['rate<=0.005']},
};
export default function () {
  const id = ids[Math.floor(Math.random() * ids.length)];
  const result = http.post(__ENV.BASE_URL + '/simple_predict?item_id=' + id, null,
    {tags: {name: '/simple_predict'}});
  slow.add(result.timings.duration > 500 || !result.status);
  unavailable.add(!result.status || result.status >= 500);
  if (result.status === 200) successful.add(result.timings.duration);
}
