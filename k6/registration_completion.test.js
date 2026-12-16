import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import { makeRegistrationRecoverySignInPayload, registrationRecoveryBase, registrationUserProfileURL, shouldRecoverRegistrationCompletion } from './registration_completion.js';

describe('registration completion retry recovery', () => {
  it('recovers an already-created account only after the completion event was observed', () => {
    assert.equal(shouldRecoverRegistrationCompletion({
      completedEvent: true,
      status: 409,
      body: JSON.stringify({ error: 'account already exists' }),
    }), true);
  });

  it('does not hide a registration that has not emitted completion', () => {
    assert.equal(shouldRecoverRegistrationCompletion({
      completedEvent: false,
      status: 409,
      body: JSON.stringify({ error: 'account already exists' }),
    }), false);
  });

  it('does not classify unrelated conflicts as successful completion', () => {
    assert.equal(shouldRecoverRegistrationCompletion({
      completedEvent: true,
      status: 409,
      body: JSON.stringify({ error: 'registration is not completed' }),
    }), false);
  });

  it('signs in with the generated registration identity and its matching password', () => {
    assert.deepEqual(makeRegistrationRecoverySignInPayload('buyer123', 'Password123!'), {
      identifier: 'buyer123',
      password: 'Password123!',
    });
  });

  it('keeps recovery requests on the API gateway for monolith-owned registrations', () => {
    assert.equal(registrationRecoveryBase('http://api-gateway:8080/api/v2'), 'http://api-gateway:8080/api/v2');
  });

  it('keeps microservice-owned registration recovery on the gateway endpoint', () => {
    assert.equal(registrationRecoveryBase('http://api-gateway:8080/api/v2'), 'http://api-gateway:8080/api/v2');
  });

  it('checks a monolith-owned user through the API gateway', () => {
    assert.equal(registrationUserProfileURL('buyer123', 'http://api-gateway:8080/api/v2'), 'http://api-gateway:8080/api/v2/users/buyer123');
  });

  it('checks a microservice-owned user through the gateway projection route', () => {
    assert.equal(registrationUserProfileURL('buyer123', 'http://api-gateway:8080/api/v2'), 'http://api-gateway:8080/api/v2/users/buyer123');
  });
});
