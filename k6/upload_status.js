// Direct uploads are successful only when object storage confirms an expected
// 2xx response. A 4xx must not be treated as success and followed by metadata
// completion, which would leave a file record without an uploaded object.
export function isExpectedDirectUploadStatus(status, expected = [200, 201, 204]) {
  return expected.includes(status);
}
