import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import { chatEventWaitState } from './chat_event_wait.js';

describe('chat creation and realtime event wait', () => {
  it('keeps waiting for chat.created when chat becomes readable at the chat deadline', () => {
    assert.equal(chatEventWaitState({
      chatStatus: 200,
      eventReceived: false,
      now: 120000,
      chatReadyDeadline: 120000,
      eventDeadline: 240000,
    }), 'wait');
  });

  it('continues only after both the chat and its event are ready', () => {
    assert.equal(chatEventWaitState({
      chatStatus: 200,
      eventReceived: true,
      now: 121000,
      chatReadyDeadline: 120000,
      eventDeadline: 240000,
    }), 'ready');
  });

  it('continues when the chat is readable and its fallback owner does not emit the service event', () => {
    assert.equal(chatEventWaitState({
      chatStatus: 200,
      eventReceived: false,
      eventExpected: false,
      now: 1000,
      chatReadyDeadline: 120000,
      eventDeadline: 240000,
    }), 'ready');
  });

  it('times out the event wait at its own deadline', () => {
    assert.equal(chatEventWaitState({
      chatStatus: 200,
      eventReceived: false,
      now: 240000,
      chatReadyDeadline: 120000,
      eventDeadline: 240000,
    }), 'timed_out');
  });

  it('times out when chat itself never becomes readable', () => {
    assert.equal(chatEventWaitState({
      chatStatus: 404,
      eventReceived: false,
      now: 120000,
      chatReadyDeadline: 120000,
      eventDeadline: 0,
    }), 'timed_out');
  });
});
