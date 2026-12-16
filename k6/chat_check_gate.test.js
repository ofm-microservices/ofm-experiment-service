import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import { runChatChecksOnce } from './chat_check_gate.js';

describe('chat retry checks', () => {
  it('records the initial chat result only once across delivery retries', () => {
    let checks = 0;
    let done = false;
    for (let attempt = 0; attempt < 4; attempt += 1) {
      done = runChatChecksOnce(done, () => { checks += 1; });
    }
    assert.equal(checks, 1);
    assert.equal(done, true);
  });
});
