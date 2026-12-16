import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import { setupTimeout } from './setup_timeout.js';

describe('full-system k6 setup timeout', () => {
  it('allows asynchronous setup to outlast k6’s default 60-second timeout', () => {
    assert.equal(setupTimeout({}), '5m');
  });

  it('honors an explicit setup timeout override', () => {
    assert.equal(setupTimeout({ K6_SETUP_TIMEOUT: '8m' }), '8m');
  });
});
