import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import { registrationEventOutcome } from './registration_event.js';

describe('registration WebSocket event handling', () => {
  it('surfaces a failed saga during the initial code-sent phase', () => {
    assert.equal(registrationEventOutcome({ type: 'registration.failed', aggregate_id: 's1' }, 's1', 'code_sent'), 'failed');
  });

  it('ignores a terminal event for another registration session', () => {
    assert.equal(registrationEventOutcome({ type: 'registration.failed', aggregate_id: 's2' }, 's1', 'code_sent'), 'ignore');
  });

  it('recognizes only the expected phase success event', () => {
    assert.equal(registrationEventOutcome({ type: 'registration.code_sent', aggregate_id: 's1' }, 's1', 'code_sent'), 'code_sent');
    assert.equal(registrationEventOutcome({ type: 'registration.completed', aggregate_id: 's1' }, 's1', 'terminal'), 'completed');
  });

  it('does not treat registration failure as a code-sent success', () => {
    assert.notEqual(registrationEventOutcome({ type: 'registration.failed', aggregate_id: 's1' }, 's1', 'code_sent'), 'code_sent');
  });
});
