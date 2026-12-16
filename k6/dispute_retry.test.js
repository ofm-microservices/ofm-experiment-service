import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import { shouldRetryDispute } from './dispute_retry.js';

describe('dispute retry policy', () => {
  it('retries transient state responses only until the deadline', () => {
    assert.equal(shouldRetryDispute(412, 100, 200), true);
    assert.equal(shouldRetryDispute(412, 200, 200), false);
    assert.equal(shouldRetryDispute(403, 100, 200), false);
    assert.equal(shouldRetryDispute(200, 100, 200), false);
  });
});
