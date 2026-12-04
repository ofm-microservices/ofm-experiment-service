export function isFaultTarget(target, service) {
  const normalizedTarget = String(target || '').trim().toLowerCase();
  const normalizedService = String(service || '').trim().toLowerCase();
  return normalizedTarget === normalizedService ||
    normalizedTarget.replace(/-service$/, '') === normalizedService.replace(/-service$/, '');
}
