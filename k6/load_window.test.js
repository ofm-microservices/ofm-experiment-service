import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import { shouldSendBusinessRequests } from './load_window.js';

describe('full-system load window', () => {
  it('allows business HTTP requests before the configured load window ends', () => {
    assert.equal(shouldSendBusinessRequests(999, 1000), true);
  });

  it('blocks every new business HTTP request at and after the load boundary', () => {
    assert.equal(shouldSendBusinessRequests(1000, 1000), false);
    assert.equal(shouldSendBusinessRequests(1100, 1000), false);
  });
});
