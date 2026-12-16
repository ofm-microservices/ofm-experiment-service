import test from 'node:test';
import assert from 'node:assert/strict';
import { acceptedFallback, realtimeCompletionSatisfied } from './fallback_response.js';

test('accepted monolith fallback response completes the realtime command wait', () => {
  const response = { status: 202, headers: { 'X-Fallback-Accepted': 'true' } };

  assert.equal(acceptedFallback(response), true);
  assert.equal(realtimeCompletionSatisfied(response, false), true);
});

test('ordinary asynchronous microservice response still requires its event', () => {
  const response = { status: 202, headers: {} };

  assert.equal(acceptedFallback(response), false);
  assert.equal(realtimeCompletionSatisfied(response, false), false);
  assert.equal(realtimeCompletionSatisfied(response, true), true);
});

test('failed responses and rejected fallback attempts do not satisfy completion', () => {
  assert.equal(acceptedFallback({ status: 503, headers: { 'X-Fallback-Accepted': 'true' } }), false);
  assert.equal(acceptedFallback({ status: 202, headers: { 'X-Fallback-Accepted': 'false' } }), false);
  assert.equal(realtimeCompletionSatisfied({ status: 500, headers: {} }, false), false);
});

test('fallback response header lookup is case insensitive', () => {
  assert.equal(acceptedFallback({ status: 200, headers: { 'x-fallback-accepted': 'true' } }), true);
});
