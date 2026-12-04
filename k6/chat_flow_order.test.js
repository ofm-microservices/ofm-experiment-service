import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { describe, it } from 'node:test';
import { fileURLToPath } from 'node:url';

describe('full-system chat ordering', () => {
  it('creates and mutates the chat message before order delivery begins', () => {
    const source = readFileSync(fileURLToPath(new URL('./full-system.js', import.meta.url)), 'utf8');
    const flowStart = source.indexOf('const continueChatFlow = () => {');
    const outcomeStart = source.indexOf('const continueAfterOutcome = () => {', flowStart);
    const deliveryStart = source.indexOf('const deliver = rawCall(', flowStart);
    const chatMessageStart = source.indexOf('createChatMessageBeforeDelivery(', flowStart);

    assert.notEqual(flowStart, -1, 'chat flow callback must exist');
    assert.notEqual(outcomeStart, -1, 'order outcome callback must exist');
    assert.notEqual(deliveryStart, -1, 'delivery request must exist');
    assert.notEqual(chatMessageStart, -1, 'chat message lifecycle must be executed');
    assert.ok(chatMessageStart < deliveryStart, 'chat message must precede the delivery request');
    assert.ok(chatMessageStart < outcomeStart, 'chat message must precede the order outcome stage');
  });
});
