// chatEventWaitState keeps resource readiness and asynchronous notification
// delivery on separate deadlines. A chat can become readable just as the
// saga's resource deadline expires, while its realtime event is still in
// transit.
export function chatEventWaitState({ chatStatus, eventReceived, eventExpected = true, now, chatReadyDeadline, eventDeadline }) {
  if (chatStatus === 200 && eventReceived) return 'ready';
  if (chatStatus === 200 && !eventExpected) return 'ready';
  if (chatStatus === 200) return eventDeadline > 0 && now >= eventDeadline ? 'timed_out' : 'wait';
  return now >= chatReadyDeadline ? 'timed_out' : 'wait';
}
