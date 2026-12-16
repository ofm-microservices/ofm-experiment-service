import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import { isRetryableResponse, attachmentCompletionRetryPolicy, attachmentReservationRetryPolicy, chatMessageRetryPolicy, orderAcceptanceRetryPolicy, orderConfirmationRetryPolicy, orderCreationRetryPolicy, registrationCompletionRetryPolicy, reviewCreationRetryPolicy } from './retry_policy.js';

describe('business command retry policy', () => {
  it('retries transient fallback and state-conflict responses when explicitly configured', () => {
    const retryable = [0, 403, 404, 409, 412, 425, 429, 500, 502, 503, 504];
    assert.equal(isRetryableResponse(403, '', retryable), true);
    assert.equal(isRetryableResponse(412, '', retryable), true);
    assert.equal(isRetryableResponse(401, '', retryable), false);
    assert.equal(isRetryableResponse(400, '{"error":"gig has no packages"}', [], ['gig has no packages']), true);
    assert.equal(isRetryableResponse(500, '{"error":"update payment intent: sql: no rows in result set"}', [500], ['no rows in result set']), true);
    assert.equal(isRetryableResponse(400, '{"error":"invalid package"}', [], ['gig has no packages']), false);
    assert.equal(isRetryableResponse(200, '', retryable), false);
  });

  it('retries order confirmation only while requirements projection is incomplete', () => {
    const policy = orderConfirmationRetryPolicy();
    assert.equal(isRetryableResponse(412, '{"error":"order requirements not completed"}', policy.statuses, policy.errors), true);
    assert.equal(isRetryableResponse(412, '{"error":"order is not payable"}', policy.statuses, policy.errors), false);
    assert.equal(policy.timeoutMs, 10_000);
  });

  it('retries buyer acceptance only while delivery state is not ready', () => {
    const policy = orderAcceptanceRetryPolicy();
    assert.equal(isRetryableResponse(412, '{"error":"order is not ready for acceptance"}', policy.statuses, policy.errors), true);
    assert.equal(isRetryableResponse(412, '{"error":"order is not ready for delivery"}', policy.statuses, policy.errors), false);
    assert.equal(policy.timeoutMs, 10_000);
  });

  it('retries review creation only while the authoritative order state is not completed', () => {
    const policy = reviewCreationRetryPolicy();
    assert.equal(isRetryableResponse(412, '{"error":"order is not completed"}', policy.statuses, policy.errors), true);
    assert.equal(isRetryableResponse(412, '{"error":"buyer does not own this order"}', policy.statuses, policy.errors), false);
    assert.equal(isRetryableResponse(500, '{"error":"database unavailable"}', policy.statuses, policy.errors), true);
    assert.equal(policy.timeoutMs, 10_000);
  });

  it('retries order creation while the package read model catches up', () => {
    const policy = orderCreationRetryPolicy();
    assert.equal(isRetryableResponse(400, '{"error":"gig has no packages"}', policy.statuses, policy.errors), true);
    assert.equal(isRetryableResponse(400, '{"error":"invalid order package"}', policy.statuses, policy.errors), true);
    assert.equal(isRetryableResponse(400, '{"error":"invalid gig state: gig projection is not ready; gig draft is incomplete"}', policy.statuses, policy.errors), true);
    assert.equal(isRetryableResponse(400, '{"error":"invalid gig"}', policy.statuses, policy.errors), false);
    assert.equal(policy.timeoutMs, 10_000);
  });

  it('retries attachment completion while monolith order or chat context is projected', () => {
    const policy = attachmentCompletionRetryPolicy();
    assert.equal(isRetryableResponse(503, '{"error":"order projection not ready"}', policy.statuses), true);
    assert.equal(isRetryableResponse(503, 'fallback chat context unavailable', policy.statuses), true);
    assert.equal(isRetryableResponse(400, '{"error":"invalid attachment"}', policy.statuses), false);
    assert.equal(policy.timeoutMs, 10_000);
  });

  it('retries chat upload reservation while fallback order context is projected', () => {
    const policy = attachmentReservationRetryPolicy();
    assert.equal(isRetryableResponse(503, 'fallback chat context unavailable', policy.statuses, policy.errors), true);
    assert.equal(isRetryableResponse(400, 'invalid chat request', policy.statuses, policy.errors), false);
    assert.equal(policy.timeoutMs, 10_000);
  });

  it('retries chat message creation while the fallback chat context is being projected', () => {
    const policy = chatMessageRetryPolicy();
    assert.equal(isRetryableResponse(503, 'fallback chat context unavailable', policy.statuses, policy.errors), true);
    assert.equal(isRetryableResponse(400, 'invalid chat message', policy.statuses, policy.errors), false);
    assert.equal(isRetryableResponse(412, '{"error":"chat is closed"}', policy.statuses, policy.errors), false);
    assert.equal(policy.timeoutMs, 10_000);
  });

  it('retries registration completion after transient status lookup failures', () => {
    const policy = registrationCompletionRetryPolicy();
    assert.equal(isRetryableResponse(500, '{"error":"internal server error"}', policy.statuses, policy.errors), true);
    assert.equal(isRetryableResponse(503, '{"error":"registration service unavailable"}', policy.statuses, policy.errors), true);
    assert.equal(isRetryableResponse(409, '{"error":"registration is not completed"}', policy.statuses, policy.errors), true);
    assert.equal(isRetryableResponse(409, '{"error":"account already exists"}', policy.statuses, policy.errors), false);
    assert.equal(policy.timeoutMs, 10_000);
  });
});
