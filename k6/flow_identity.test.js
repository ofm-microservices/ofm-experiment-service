import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import { createFlowIdentities, createIdentitySuffix, registrationOwnerFromHeaders, shouldUseSignInProbe } from './flow_identity.js';

describe('full-system flow identities', () => {
  it('creates unique identity suffixes without depending on per-iteration k6 globals', () => {
    assert.equal(createIdentitySuffix(1234, 0.25), '1234-250000000');
    assert.equal(createIdentitySuffix(1234, 0.75), '1234-750000000');
  });

  it('provisions one seller and one buyer for the run instead of registering users per iteration', () => {
    const registered = [];
    const createUser = role => {
      registered.push(role);
      return { token: `${role}-token`, username: `${role}-user`, userID: `${role}-id` };
    };

    const identities = createFlowIdentities(createUser);

    assert.deepEqual(registered, ['seller', 'buyer']);
    assert.equal(identities.seller.token, 'seller-token');
    assert.equal(identities.buyer.token, 'buyer-token');
  });

  it('does not start buyer registration when seller registration fails', () => {
    const registered = [];
    assert.throws(() => createFlowIdentities(role => {
      registered.push(role);
      return { token: '' };
    }), /seller registration failed/);
    assert.deepEqual(registered, ['seller']);
  });

  it('keeps a monolith-fallback registration on the monolith-issued session token', () => {
    assert.equal(registrationOwnerFromHeaders({ 'X-Fallback-Accepted': 'true' }), 'monolith');
    assert.equal(registrationOwnerFromHeaders({ 'x-fallback-accepted': 'true' }), 'monolith');
    assert.equal(registrationOwnerFromHeaders({}), 'microservice');
    assert.equal(registrationOwnerFromHeaders({ 'X-Fallback-Accepted': 'false' }), 'microservice');
    assert.equal(shouldUseSignInProbe(true), false, 'a token returned by completed registration is already the authenticated session');
    assert.equal(shouldUseSignInProbe(false), true, 'fixture identities still exercise the sign-in endpoint');
  });
});
