export function isRetryableResponse(status, body, retryableStatuses, retryableErrors = []) {
  return retryableStatuses.includes(status) || retryableErrors.some(error => String(body || '').includes(error));
}

export function orderConfirmationRetryPolicy() {
  return {
    statuses: [0, 500, 502, 503, 504],
    errors: ['order requirements not completed'],
    timeoutMs: 10_000,
  };
}

export function orderAcceptanceRetryPolicy() {
  return {
    statuses: [0, 500, 502, 503, 504],
    errors: ['order is not ready for acceptance'],
    timeoutMs: 10_000,
  };
}

export function reviewCreationRetryPolicy() {
  return {
    statuses: [0, 500, 502, 503, 504],
    errors: ['order is not completed'],
    timeoutMs: 10_000,
  };
}

export function orderCreationRetryPolicy() {
  return {
    statuses: [0, 404, 500, 502, 503, 504],
    errors: [
      'gig has no packages',
      'invalid order package',
      'gig projection is not ready',
      'gig draft is incomplete',
    ],
    timeoutMs: 10_000,
  };
}

export function attachmentCompletionRetryPolicy() {
  return {
    statuses: [0, 404, 409, 412, 425, 429, 500, 502, 503, 504],
    errors: [],
    timeoutMs: 10_000,
  };
}

export function attachmentReservationRetryPolicy() {
  return {
    statuses: [0, 404, 409, 412, 425, 429, 500, 502, 503, 504],
    errors: ['fallback chat context unavailable', 'fallback chat participant mapping unavailable'],
    timeoutMs: 10_000,
  };
}

export function chatMessageRetryPolicy() {
  return {
    // A closed chat is a terminal business state, not a projection race.
    statuses: [0, 404, 409, 425, 429, 500, 502, 503, 504],
    errors: ['fallback chat context unavailable', 'fallback chat participant mapping unavailable'],
    timeoutMs: 10_000,
  };
}

export function registrationCompletionRetryPolicy() {
  return {
    // The completion endpoint reads saga state before issuing tokens. A
    // transient gateway-to-saga failure or a just-completed status read is
    // retryable; already-existing accounts and claimed tokens are terminal.
    statuses: [0, 500, 502, 503, 504],
    errors: ['registration is not completed'],
    timeoutMs: 10_000,
  };
}
