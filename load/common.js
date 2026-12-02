import http from 'k6/http';
import { randomBytes } from 'k6/crypto';

const apiURL = (__ENV.API_URL || 'http://127.0.0.1:18080').replace(/\/$/, '');

export function positiveInteger(name, fallback) {
  const value = Number(__ENV[name] || fallback);
  if (!Number.isSafeInteger(value) || value <= 0) {
    throw new Error(name + ' must be a positive integer');
  }
  return value;
}

export function eventID() {
  const bytes = new Uint8Array(randomBytes(16));
  bytes[6] = (bytes[6] & 0x0f) | 0x40;
  bytes[8] = (bytes[8] & 0x3f) | 0x80;
  const hex = Array.from(bytes, (byte) => byte.toString(16).padStart(2, '0')).join('');
  return [hex.slice(0, 8), hex.slice(8, 12), hex.slice(12, 16), hex.slice(16, 20), hex.slice(20)].join('-');
}

export function publishEvent(id) {
  return http.post(apiURL + '/v1/events', JSON.stringify({
    id,
    type: 'view',
    occurred_at: new Date().toISOString(),
    amount_minor: 0,
  }), {
    headers: { 'Content-Type': 'application/json' },
    tags: { name: 'POST /v1/events' },
    timeout: '5s',
  });
}
