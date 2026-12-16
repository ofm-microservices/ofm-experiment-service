const retryableDisputeStatuses = new Set([0, 404, 409, 412, 425, 429, 500, 502, 503, 504]);

// A dispute can be rejected briefly while its prerequisite order state catches up.
export function shouldRetryDispute(status, now, deadline) {
  return retryableDisputeStatuses.has(status) && now < deadline;
}
