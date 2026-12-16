// A terminal completion event is authoritative for the registration saga. If
// the completion HTTP request then reports an existing account, authenticate
// that account and verify it before treating setup as successful.
export function shouldRecoverRegistrationCompletion({ completedEvent, status, body }) {
  if (!completedEvent || status !== 409) return false;
  try {
    return JSON.parse(body || '{}').error === 'account already exists';
  } catch (_) {
    return false;
  }
}

export function makeRegistrationRecoverySignInPayload(username, password) {
  return { identifier: username, password };
}

export function registrationRecoveryBase(gatewayBase) {
  return gatewayBase;
}

export function registrationUserProfileURL(username, gatewayBase) {
  const apiBase = registrationRecoveryBase(gatewayBase);
  return `${apiBase}/users/${encodeURIComponent(username)}`;
}
