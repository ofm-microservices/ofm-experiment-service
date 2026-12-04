// scenarioStartTime safely reads k6 scenario metadata, which is unavailable
// during init and setup but accessible while a VU runs a scenario.
export function scenarioStartTime(readStart, fallback = Date.now()) {
  try {
    const start = readStart();
    const milliseconds = typeof start === 'number'
      ? start
      : start && typeof start.getTime === 'function'
        ? start.getTime()
        : Date.parse(String(start));
    return Number.isFinite(milliseconds) ? milliseconds : fallback;
  } catch (_) {
    return fallback;
  }
}
