import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import { scenarioStartTime } from './execution_context.js';

describe('k6 execution context', () => {
  it('uses the current time when setup has no scenario context', () => {
    assert.equal(scenarioStartTime(() => { throw new Error('outside VU context'); }, 1234), 1234);
  });

  it('accepts k6 numeric and date scenario start values', () => {
    assert.equal(scenarioStartTime(() => 4567, 1234), 4567);
    assert.equal(scenarioStartTime(() => new Date(4567), 1234), 4567);
  });
});
