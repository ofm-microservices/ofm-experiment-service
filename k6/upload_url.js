// Resolve recovery upload paths returned by the monolith while preserving
// absolute pre-signed object-storage URLs returned by the owning service.
export function resolveDirectUploadURL(uploadURL, apiBaseURL) {
  const candidate = String(uploadURL || '').trim();
  if (!candidate) return '';

  if (/^[a-z][a-z0-9+.-]*:\/\//i.test(candidate)) return candidate;
  const apiScheme = String(apiBaseURL || '').match(/^([a-z][a-z0-9+.-]*:)/i);
  const apiAuthority = String(apiBaseURL || '').match(/^[a-z][a-z0-9+.-]*:\/\/[^/]+/i);
  if (!apiScheme || !apiAuthority) return '';
  if (candidate.startsWith('//')) return `${apiScheme[1]}${candidate}`;
  return `${apiAuthority[0]}${candidate.startsWith('/') ? candidate : `/${candidate}`}`;
}
