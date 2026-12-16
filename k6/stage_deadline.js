export function stageDeadline(currentDeadline, now, timeoutMs) {
  return currentDeadline || now + timeoutMs;
}
