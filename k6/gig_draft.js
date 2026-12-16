// isGigDraftReady confirms that the created draft is available to the
// following update commands through the primary service or monolith fallback.
export function isGigDraftReady(status) {
  return status >= 200 && status < 300;
}

// A monolith fallback create is only a partial draft until the following
// mutation commands complete, so it cannot be used as a readiness gate here.
export function shouldWaitForGigDraftBeforeMutations(fallbackAccepted) {
  return !fallbackAccepted;
}

// shouldRetryGigDraftRead identifies responses that can occur while an
// accepted asynchronous draft-creation command is being persisted/projected.
export function shouldRetryGigDraftRead(status, body = '') {
  if (status === 404 || status === 503) return true;
  if (status !== 400) return false;
  try {
    return JSON.parse(String(body || '')).error === 'unknown identifier';
  } catch (_) {
    return String(body || '').includes('unknown identifier');
  }
}
