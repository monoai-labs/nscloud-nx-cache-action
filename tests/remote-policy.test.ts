import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { request } from 'node:http';
import { startConfiguredServer } from '../src/runtime.js';
import { isCode, LocalStore } from '../src/local-store.js';
import type { RemoteStore } from '../src/artifact-store.js';
import type { CacheEvent } from '../src/metrics.js';
import { archiveNames, chunks, withTemporaryDirectory as sandbox } from './helpers.js';
import { HttpMethod } from '../src/http.js';
import { CacheTier, CacheOperation } from '../src/metrics.js';
import { MEBIBYTE, SECOND_MS } from '../src/units.js';

type UploadMode = 'declared' | 'chunked' | 'unfinished chunked';

interface UploadResponse {
  status: number;
  connection: string | undefined;
  contentLength: string | undefined;
}

function oversizedUpload(
  url: string,
  headers: { authorization: string },
  mode: UploadMode,
  accepted: string,
  extra: string,
): Promise<UploadResponse> {
  return new Promise((resolve, reject) => {
    let received: UploadResponse | undefined;
    const upload = request(
      url,
      {
        method: HttpMethod.Put,
        headers: {
          ...headers,
          ...(mode === 'declared'
            ? { 'content-length': Buffer.byteLength(accepted) + Buffer.byteLength(extra) }
            : {}),
        },
        signal: AbortSignal.timeout(5 * SECOND_MS),
      },
      (response) => {
        response.once('error', reject);
        response.once('end', () => {
          received = {
            status: response.statusCode ?? 0,
            connection: response.headers.connection,
            contentLength: response.headers['content-length'],
          };
          if (mode === 'unfinished chunked') {
            upload.destroy();
          }
        });
        response.resume();
      },
    );
    upload.once('error', reject);
    upload.once('close', () => {
      if (!received || (mode !== 'unfinished chunked' && !upload.writableFinished)) {
        reject(new Error('Oversized upload closed before completion'));
        return;
      }

      resolve(received);
    });
    upload.write(accepted);
    upload.write(extra);
    if (mode !== 'unfinished chunked') {
      upload.end();
    }
  });
}

const uploads: { mode: UploadMode; extraBytes: number }[] = [
  { mode: 'declared', extraBytes: 1 },
  { mode: 'chunked', extraBytes: 1 },
  { mode: 'unfinished chunked', extraBytes: 1 },
  { mode: 'declared', extraBytes: MEBIBYTE },
  { mode: 'chunked', extraBytes: MEBIBYTE },
];
for (const { mode, extraBytes } of uploads) {
  for (const strict of [false, true]) {
    test(`configured ${strict ? 'strict' : 'fail-open'} discards ${mode} PUTs ${extraBytes} byte(s) over the limit`, () =>
      sandbox(async (directory) => {
        const accepted = 'accepted';
        const maxBytes = Buffer.byteLength(accepted);
        const events: CacheEvent[] = [];
        const publications: { hash: string; body: string }[] = [];
        const store = new LocalStore(directory, maxBytes);
        const remote: RemoteStore = {
          async get() {
            return null;
          },
          async put(hash, file) {
            publications.push({ hash, body: await readFile(file, 'utf8') });
            return true;
          },
        };
        const server = await startConfiguredServer(
          {
            NX_ARCHIVE_DIRECTORY: directory,
            NX_ARTIFACT_PREFIX: 'test/prefix',
            NX_CACHE_ARCHIVE_BYTES: String(maxBytes),
            ...(strict ? { NX_CACHE_FAILURE_MODE: 'strict' } : {}),
          },
          (event) => events.push(event),
          async () => remote,
        );
        const headers = { authorization: `Bearer ${server.token}` };

        try {
          const response = await oversizedUpload(
            `${server.url}/v1/cache/large`,
            headers,
            mode,
            accepted,
            '!'.repeat(extraBytes),
          );
          assert.equal(response.status, strict ? 413 : 200);
          assert.equal(response.connection, 'close');
          assert.equal(response.contentLength, '0');
          assert.deepEqual(
            events.map(({ operation, tier, hash, errorCode }) => ({
              operation,
              tier,
              hash,
              errorCode,
            })),
            [
              {
                operation: CacheOperation.Put,
                tier: CacheTier.Error,
                hash: 'large',
                errorCode: 'cache-operation',
              },
            ],
          );
          await server.drain();
          assert.equal(await store.get('large'), null);
          assert.deepEqual(
            await archiveNames(store.directory).catch((error: unknown) => {
              if (isCode(error, 'ENOENT')) {
                return [];
              }
              throw error;
            }),
            [],
          );
          assert.deepEqual(publications, []);

          const next = await fetch(`${server.url}/v1/cache/large`, {
            method: HttpMethod.Put,
            headers,
            body: accepted,
          });
          assert.equal(next.status, 200);
          await server.drain();
          assert.deepEqual(publications, [{ hash: 'large', body: accepted }]);
          assert.equal(await readFile((await store.get('large')) ?? '', 'utf8'), accepted);
        } finally {
          await server.close();
        }
      }));
  }
}

test('authorization and global read-only policy precede fail-open oversized PUTs', () =>
  sandbox(async (directory) => {
    const events: CacheEvent[] = [];
    const server = await startConfiguredServer(
      {
        NX_ARCHIVE_DIRECTORY: directory,
        NX_CACHE_ACCESS: 'read-only',
        NX_CACHE_ARCHIVE_BYTES: '2',
      },
      (event) => events.push(event),
    );

    try {
      const url = `${server.url}/v1/cache/large`;
      const unauthorized = await fetch(url, { method: HttpMethod.Put, body: 'too large' });
      assert.equal(unauthorized.status, 401);
      assert.deepEqual(events, []);

      const forbidden = await fetch(url, {
        method: HttpMethod.Put,
        headers: { authorization: `Bearer ${server.token}` },
        body: 'too large',
      });
      assert.equal(forbidden.status, 403);
      assert.deepEqual(
        events.map(({ operation, tier }) => ({ operation, tier })),
        [{ operation: CacheOperation.Put, tier: CacheTier.ReadOnly }],
      );
      assert.equal(await new LocalStore(directory, 2).get('large'), null);
    } finally {
      await server.close();
    }
  }));

test('remote read-only accepts local writes, reads remote, and skips publication', () =>
  sandbox(async (directory) => {
    const events: CacheEvent[] = [];
    let lookups = 0;
    let publications = 0;
    const remote: RemoteStore = {
      async get() {
        lookups++;

        return chunks('remote-archive');
      },
      async put() {
        publications++;

        return true;
      },
    };

    const server = await startConfiguredServer(
      {
        NX_ARCHIVE_DIRECTORY: directory,
        NX_ARTIFACT_PREFIX: 'test/prefix',
        NX_CACHE_REMOTE_ACCESS: 'read-only',
      },
      (event) => events.push(event),
      async () => remote,
    );
    const headers = { authorization: `Bearer ${server.token}` };

    try {
      assert.equal(
        (
          await fetch(`${server.url}/v1/cache/local`, {
            method: HttpMethod.Put,
            headers,
            body: 'local-archive',
          })
        ).status,
        200,
      );

      assert.equal(
        await (await fetch(`${server.url}/v1/cache/local`, { headers })).text(),
        'local-archive',
      );

      assert.equal(
        await (await fetch(`${server.url}/v1/cache/fromremote`, { headers })).text(),
        'remote-archive',
      );

      assert.equal(
        await (await fetch(`${server.url}/v1/cache/fromremote`, { headers })).text(),
        'remote-archive',
      );
      assert.equal(lookups, 1);
      assert.equal(publications, 0);
      assert.equal(events.filter((event) => event.tier === CacheTier.Policy).length, 1);
      assert.equal(
        events.filter(
          (event) => event.operation === CacheOperation.Put && event.tier === CacheTier.Local,
        ).length,
        1,
      );
    } finally {
      await server.close();
    }
  }));

test('remote startup failure retains local caching in fail-open mode', () =>
  sandbox(async (directory) => {
    const events: CacheEvent[] = [];
    const server = await startConfiguredServer(
      { NX_ARCHIVE_DIRECTORY: directory, NX_ARTIFACT_PREFIX: 'test/prefix' },
      (event) => events.push(event),
      async () => {
        throw new Error('unavailable');
      },
    );
    const headers = { authorization: `Bearer ${server.token}` };

    try {
      assert.equal(
        (
          await fetch(`${server.url}/v1/cache/local`, {
            method: HttpMethod.Put,
            headers,
            body: 'archive',
          })
        ).status,
        200,
      );

      assert.equal(
        await (await fetch(`${server.url}/v1/cache/local`, { headers })).text(),
        'archive',
      );
      assert.equal(
        await readFile((await new LocalStore(directory).get('local')) ?? '', 'utf8'),
        'archive',
      );
      assert.equal(events.filter((event) => event.tier === CacheTier.Unavailable).length, 1);
    } finally {
      await server.close();
    }
  }));

test('strict remote setup failure rejects startup', () =>
  sandbox(async (directory) => {
    await assert.rejects(
      startConfiguredServer(
        {
          NX_ARCHIVE_DIRECTORY: directory,
          NX_ARTIFACT_PREFIX: 'test/prefix',
          NX_CACHE_FAILURE_MODE: 'strict',
        },
        () => {},
        async () => {
          throw new Error('unavailable');
        },
      ),
    );
  }));

test('strict remote lookup failure is visible after startup', () =>
  sandbox(async (directory) => {
    const remote: RemoteStore = {
      async get() {
        throw new Error('unavailable');
      },
      async put() {
        return true;
      },
    };
    const server = await startConfiguredServer(
      {
        NX_ARCHIVE_DIRECTORY: directory,
        NX_ARTIFACT_PREFIX: 'test/prefix',
        NX_CACHE_FAILURE_MODE: 'strict',
      },
      () => {},
      async () => remote,
    );

    try {
      const response = await fetch(`${server.url}/v1/cache/absent`, {
        headers: { authorization: `Bearer ${server.token}` },
      });
      assert.equal(response.status, 500);
    } finally {
      await server.close();
    }
  }));

test('without an Artifact prefix the remote factory is never called', () =>
  sandbox(async (directory) => {
    const server = await startConfiguredServer(
      { NX_ARCHIVE_DIRECTORY: directory },
      () => {},
      async () => {
        throw new Error('unexpected remote setup');
      },
    );

    try {
      const response = await fetch(`${server.url}/v1/cache/absent`, {
        headers: { authorization: `Bearer ${server.token}` },
      });
      assert.equal(response.status, 404);
    } finally {
      await server.close();
    }
  }));

test('legacy read-only remains stricter than remote read-only', () =>
  sandbox(async (directory) => {
    const server = await startConfiguredServer(
      {
        NX_ARCHIVE_DIRECTORY: directory,
        NX_CACHE_ACCESS: 'read-only',
        NX_CACHE_REMOTE_ACCESS: 'read-only',
      },
      () => {},
    );

    try {
      const response = await fetch(`${server.url}/v1/cache/local`, {
        method: HttpMethod.Put,
        headers: { authorization: `Bearer ${server.token}` },
        body: 'archive',
      });
      assert.equal(response.status, 403);
    } finally {
      await server.close();
    }
  }));

test('default remote access still publishes', () =>
  sandbox(async (directory) => {
    let count = 0;
    const remote: RemoteStore = {
      async get() {
        return null;
      },
      async put() {
        count++;

        return true;
      },
    };
    const server = await startConfiguredServer(
      { NX_ARCHIVE_DIRECTORY: directory, NX_ARTIFACT_PREFIX: 'test/prefix' },
      () => {},
      async () => remote,
    );

    try {
      const response = await fetch(`${server.url}/v1/cache/local`, {
        method: HttpMethod.Put,
        headers: { authorization: `Bearer ${server.token}` },
        body: 'archive',
      });
      assert.equal(response.status, 200);
    } finally {
      await server.close();
    }

    assert.equal(count, 1);
  }));

test('invalid remote access setting is rejected', () =>
  sandbox(async (directory) => {
    await assert.rejects(
      startConfiguredServer(
        { NX_ARCHIVE_DIRECTORY: directory, NX_CACHE_REMOTE_ACCESS: 'unknown' },
        () => {},
      ),
      /Invalid remote cache access/,
    );
  }));
