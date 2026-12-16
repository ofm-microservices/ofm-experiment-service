import test from 'node:test';
import assert from 'node:assert/strict';
import { isExpectedDirectUploadStatus } from './upload_status.js';

test('direct upload only succeeds for the expected 2xx response', () => {
  const expected = [200, 201, 204];
  for (const status of expected) assert.equal(isExpectedDirectUploadStatus(status, expected), true);
  for (const status of [0, 301, 400, 403, 404, 500]) assert.equal(isExpectedDirectUploadStatus(status, expected), false);
});
