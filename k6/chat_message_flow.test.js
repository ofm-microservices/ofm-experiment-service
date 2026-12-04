import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import { createChatMessageBeforeDelivery } from './chat_message_flow.js';

describe('chat message lifecycle before order delivery', () => {
  it('creates, edits, and deletes the message in order while the chat is open', () => {
    const calls = [];
    const result = createChatMessageBeforeDelivery(
      () => { calls.push('create'); return { status: 201, body: { id: 'message-1' } }; },
      response => response.body.id,
      id => { calls.push(`edit:${id}`); return { status: 200 }; },
      id => { calls.push(`delete:${id}`); return { status: 204 }; },
    );

    assert.deepEqual(calls, ['create', 'edit:message-1', 'delete:message-1']);
    assert.equal(result.ok, true);
    assert.equal(result.messageID, 'message-1');
  });

  it('does not edit or delete when message creation fails', () => {
    const calls = [];
    const result = createChatMessageBeforeDelivery(
      () => { calls.push('create'); return { status: 412, body: { error: 'chat is closed' } }; },
      () => 'message-1',
      () => { calls.push('edit'); return { status: 200 }; },
      () => { calls.push('delete'); return { status: 204 }; },
    );

    assert.deepEqual(calls, ['create']);
    assert.equal(result.ok, false);
    assert.equal(result.stage, 'create');
  });
});
