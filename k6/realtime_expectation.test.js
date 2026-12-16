import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import { shouldRequireRealtimeEvent } from './realtime_expectation.js';

describe('fallback realtime event expectations', () => {
  it('requires realtime evidence for successful microservice-owned commands', () => {
    assert.equal(shouldRequireRealtimeEvent({ status: 200, headers: {} }), true);
  });

  it('does not require a microservice event for an accepted monolith fallback', () => {
    assert.equal(shouldRequireRealtimeEvent({ status: 200, headers: { 'X-Fallback-Accepted': 'true' } }), false);
  });

  it('does not require a downstream event when the owning operation already fell back', () => {
    assert.equal(shouldRequireRealtimeEvent({ status: 200, headers: {} }, true), false);
  });

  it('does not treat unsuccessful commands as missing-event failures', () => {
    assert.equal(shouldRequireRealtimeEvent({ status: 503, headers: {} }), false);
  });
});
