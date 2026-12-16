import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import test from 'node:test';

const k6Dir = path.dirname(fileURLToPath(import.meta.url));

test('k6 image copies every local module imported by the full-system entrypoint', async () => {
  const dockerfile = await readFile(path.join(k6Dir, 'Dockerfile'), 'utf8');
  const copiedModules = new Set(
    [...dockerfile.matchAll(/^COPY\s+k6\/([^\s]+)\s+\/work\/([^\s]+)\s*$/gm)]
      .map(([, source, destination]) => ({ source, destination }))
      .filter(({ source, destination }) => source === destination)
      .map(({ source }) => source),
  );
  const pending = ['full-system.js'];
  const visited = new Set();

  while (pending.length > 0) {
    const moduleName = pending.pop();
    if (visited.has(moduleName)) continue;
    visited.add(moduleName);

    assert.ok(
      copiedModules.has(moduleName),
      `k6/Dockerfile must copy k6/${moduleName} to /work/${moduleName}`,
    );

    const source = await readFile(path.join(k6Dir, moduleName), 'utf8');
    for (const [, importedPath] of source.matchAll(/(?:from\s*|import\s*)['"](\.\/[^'"]+\.js)['"]/g)) {
      pending.push(path.basename(importedPath));
    }
  }
});
