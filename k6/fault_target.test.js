import { test } from 'node:test';
import assert from 'node:assert/strict';
import { isFaultTarget } from './fault_target.js';

test('mixed profile outage target remains independent from wildcard injection target', () => {
  assert.equal(isFaultTarget('gig-service', 'gig'), true);
  assert.equal(isFaultTarget('*', 'gig'), false);
});

test('outage target accepts service names with or without the service suffix', () => {
  assert.equal(isFaultTarget('chat', 'chat-service'), true);
  assert.equal(isFaultTarget(' chat-service ', 'chat'), true);
});
