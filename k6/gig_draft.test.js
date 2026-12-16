import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import { isGigDraftReady, shouldRetryGigDraftRead, shouldWaitForGigDraftBeforeMutations } from './gig_draft.js';

describe('gig draft fallback readiness', () => {
  it('retries missing draft reads while the accepted create command is being applied', () => {
    assert.equal(shouldRetryGigDraftRead(404, ''), true);
    assert.equal(shouldRetryGigDraftRead(400, '{"error":"unknown identifier"}'), true);
    assert.equal(shouldRetryGigDraftRead(503, ''), true);
  });

  it('stops retrying permanent client errors and accepts only a successful read', () => {
    assert.equal(shouldRetryGigDraftRead(403, ''), false);
    assert.equal(shouldRetryGigDraftRead(200, ''), false);
    assert.equal(isGigDraftReady(200), true);
    assert.equal(isGigDraftReady(404), false);
  });

  it('does not wait for a complete draft after monolith accepted fallback creation', () => {
    assert.equal(shouldWaitForGigDraftBeforeMutations(true), false);
    assert.equal(shouldWaitForGigDraftBeforeMutations(false), true);
  });
});
