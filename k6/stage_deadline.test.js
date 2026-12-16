import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import { stageDeadline } from './stage_deadline.js';

describe('full-system stage deadlines', () => {
  it('starts a stage timeout when that stage begins', () => {
    assert.equal(stageDeadline(0, 1000, 120000), 121000);
  });

  it('does not reset the timeout when a stage retries', () => {
    assert.equal(stageDeadline(121000, 90000, 120000), 121000);
  });
});
