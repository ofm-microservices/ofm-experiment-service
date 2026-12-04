export function isRetryableResponse(status, body, retryableStatuses, retryableErrors = []) {
  return retryableStatuses.includes(status) || retryableErrors.some(error => String(body || '').includes(error));
}

export function orderConfirmationRetryPolicy() {
  return {
    statuses: [0, 500, 502, 503, 504],
    errors: ['order requirements not completed'],
    maxAttempts: 38,
  };
}

export function orderAcceptanceRetryPolicy() {
  return {
    statuses: [0, 500, 502, 503, 504],
    errors: ['order is not ready for acceptance'],
    maxAttempts: 38,
  };
}

export function reviewCreationRetryPolicy() {
  return {
    statuses: [0, 500, 502, 503, 504],
    errors: ['order is not completed'],
    maxAttempts: 12,
  };
}

export function orderCreationRetryPolicy() {
  return {
    statuses: [0, 404, 500, 502, 503, 504],
    errors: ['gig has no packages', 'invalid order package'],
    maxAttempts: 12,
  };
}

export function attachmentCompletionRetryPolicy() {
  return {
    statuses: [0, 404, 409, 412, 425, 429, 500, 502, 503, 504],
    errors: [],
    maxAttempts: 12,
  };
}

export function attachmentReservationRetryPolicy() {
  return {
    statuses: [0, 404, 409, 412, 425, 429, 500, 502, 503, 504],
    errors: ['fallback chat context unavailable', 'fallback chat participant mapping unavailable'],
    maxAttempts: 12,
  };
}

export function chatMessageRetryPolicy() {
  return {
    // A closed chat is a terminal business state, not a projection race.
    statuses: [0, 404, 409, 425, 429, 500, 502, 503, 504],
    errors: ['fallback chat context unavailable', 'fallback chat participant mapping unavailable'],
    maxAttempts: 12,
  };
}
