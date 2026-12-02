import { check } from 'k6';
import { Counter } from 'k6/metrics';
import { eventID, positiveInteger, publishEvent } from './common.js';

const acceptedEvents = new Counter('ingest_accepted_events');
const preAllocatedVUs = positiveInteger('INGEST_PREALLOCATED_VUS', 20);
const maxVUs = positiveInteger('INGEST_MAX_VUS', 100);

if (preAllocatedVUs > maxVUs) {
  throw new Error('INGEST_PREALLOCATED_VUS must be at most INGEST_MAX_VUS');
}

export const options = {
  scenarios: {
    ingest: {
      executor: 'constant-arrival-rate',
      rate: positiveInteger('INGEST_RATE', 25),
      timeUnit: '1s',
      duration: __ENV.INGEST_DURATION || '60s',
      preAllocatedVUs,
      maxVUs,
    },
  },
  summaryTrendStats: ['med', 'p(95)', 'max'],
  thresholds: {
    dropped_iterations: ['count==0'],
    'checks{check:ingest_accepted}': ['rate==1'],
  },
};

export default function () {
  const response = publishEvent(eventID());
  const accepted = check(response, { ingest_accepted: (result) => result.status === 202 });
  acceptedEvents.add(accepted ? 1 : 0);
}
