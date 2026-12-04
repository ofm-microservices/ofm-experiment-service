import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import { gigPublishProjectionComplete, paymentIntentAction } from './payment_flow.js';

describe('full-system event evidence', () => {
  it('sends fake Stripe only for service-owned payment intents', () => {
    assert.equal(paymentIntentAction('01a233a6-1234-7abc-8def-0123456789ab', false, true), 'send_webhook');
    assert.equal(paymentIntentAction('01a233a6-1234-7abc-8def-0123456789ab', true, true), 'send_legacy_webhook');
    assert.equal(paymentIntentAction('22283893', true, false), 'send_legacy_webhook');
    assert.equal(paymentIntentAction('22283893', false, false), 'invalid');
    assert.equal(paymentIntentAction('', false, false), 'missing');
  });

  it('accepts the projection completion notification as publish evidence', () => {
    assert.equal(gigPublishProjectionComplete({ 'gig.projection_completed': { type: 'gig.projection_completed' } }), true);
    assert.equal(gigPublishProjectionComplete({ 'gig.published': { type: 'gig.published' } }), false);
  });
});
