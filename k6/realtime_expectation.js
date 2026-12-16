import { acceptedFallback } from './fallback_response.js';

// Only require an asynchronous event when the successful command is owned by
// the microservice path. A gateway-accepted monolith fallback completes
// through its HTTP acknowledgement and does not promise the microservice WS event.
export function shouldRequireRealtimeEvent(response, ownerFallbackAccepted = false) {
  const status = Number(response && response.status) || 0;
  return status >= 200 && status < 300 && !ownerFallbackAccepted && !acceptedFallback(response);
}
