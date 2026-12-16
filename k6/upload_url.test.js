import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import { resolveDirectUploadURL } from './upload_url.js';

describe('direct upload URL resolution', () => {
  it('resolves relative monolith recovery upload paths against the API origin', () => {
    assert.equal(
      resolveDirectUploadURL('/api/v2/migration/uploads/chat-attachments/file.txt', 'http://api.ofm.local/api/v2'),
      'http://api.ofm.local/api/v2/migration/uploads/chat-attachments/file.txt',
    );
  });

  it('preserves absolute pre-signed storage URLs', () => {
    const signed = 'http://rustfs.localhost/bucket/object?signature=abc';
    assert.equal(resolveDirectUploadURL(signed, 'http://api.ofm.local/api/v2'), signed);
  });

  it('resolves upload URLs in the k6 runtime without the browser URL global', () => {
    const browserURL = globalThis.URL;
    try {
      globalThis.URL = undefined;
      assert.equal(
        resolveDirectUploadURL('/api/v2/migration/uploads/chat/file.txt', 'http://api-gateway:8080/api/v2'),
        'http://api-gateway:8080/api/v2/migration/uploads/chat/file.txt',
      );
    } finally {
      globalThis.URL = browserURL;
    }
  });
});
