export function setupTimeout(env = {}) {
  return env.K6_SETUP_TIMEOUT || '5m';
}
