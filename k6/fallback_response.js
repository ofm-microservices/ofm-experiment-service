function responseStatus(response) {
  return Number(response && response.status) || 0;
}

function fallbackAcceptedHeader(response) {
  const headers = response && response.headers;
  if (!headers || typeof headers !== 'object') return '';
  const key = Object.keys(headers).find(name => name.toLowerCase() === 'x-fallback-accepted');
  return key ? String(headers[key]).trim().toLowerCase() : '';
}

// acceptedFallback identifies a successful gateway response served by the
// monolith. Those commands do not necessarily emit microservice WebSocket
// events, so their completion is verified by the caller's subsequent reads.
export function acceptedFallback(response) {
  const status = responseStatus(response);
  return status >= 200 && status < 300 && fallbackAcceptedHeader(response) === 'true';
}

// realtimeCompletionSatisfied keeps event confirmation mandatory for ordinary
// asynchronous microservice commands while allowing accepted fallback writes
// to proceed to their authoritative read/projection checks.
export function realtimeCompletionSatisfied(response, eventReceived) {
  const status = responseStatus(response);
  return status >= 200 && status < 300 && (Boolean(eventReceived) || acceptedFallback(response));
}
