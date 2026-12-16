// createFlowIdentities provisions the shared seller/buyer pair once in k6
// setup so arrival-rate iterations spend their time exercising business flows,
// not creating another pair of accounts on every iteration.
export function createIdentitySuffix(now = Date.now(), random = Math.random()) {
  return `${now}-${Math.floor(random * 1_000_000_000)}`;
}

export function createFlowIdentities(createUser) {
  const seller = createUser('seller');
  if (!seller || !seller.token) throw new Error('seller registration failed');

  const buyer = createUser('buyer');
  if (!buyer || !buyer.token) throw new Error('buyer registration failed');

  return { seller, buyer };
}

export function registrationOwnerFromHeaders(headers = {}) {
  const fallbackAccepted = headers['X-Fallback-Accepted'] ?? headers['x-fallback-accepted'];
  const migrationOwner = headers['X-Migration-Owner'] ?? headers['x-migration-owner'];
  if (String(migrationOwner || '').toLowerCase() === 'monolith' || String(fallbackAccepted || '').toLowerCase() === 'true') {
    return 'monolith';
  }
  return 'microservice';
}

export function shouldUseSignInProbe(createUsers) {
  return !createUsers;
}
