import { createHash } from 'node:crypto';
import * as z from 'zod/v4';
import { checkRange } from './files-range.js';
import type { Dataset, DatasetContext, DatasetFile } from './types.js';

// Accept a plain SeaweedFS reference or an Omnigent receipt with additional provenance fields.
const receipt = z.object({
  uri: z.string(),
  eTag: z.string().regex(/^"[\x21\x23-\x7e\x80-\xff]*"$/),
  size: z.number().int().nonnegative(),
  rows: z.number().int().nonnegative().optional(),
  format: z.enum(['parquet', 'arrow']).optional(),
  sha256: z.string().regex(/^[a-f\d]{64}$/i).optional(),
});
type Receipt = z.infer<typeof receipt>;

function filerBase(value: string): string {
  if (URL.canParse(value)) {
    const url = new URL(value);
    const loopback = /^(?:localhost|127\.\d+\.\d+\.\d+|\[::1\])$/i.test(url.hostname);
    if (!url.username && !url.password && !/[?#]/.test(value) &&
        (url.protocol === 'https:' || (url.protocol === 'http:' && loopback))) {
      return url.href.replace(/\/+$/, '');
    }
  }
  throw new Error('Use a SeaweedFS HTTPS or loopback HTTP endpoint with an optional path prefix.');
}

function filerPath(uri: string): string {
  const prefix = 'seaweedfs:///';
  try {
    const encoded = uri.slice(prefix.length).split('/');
    const valid = encoded.every((part) => {
      const name = decodeURIComponent(part);
      return name && name !== '.' && name !== '..' && !name.includes('/') && !name.includes('\\') &&
        !Array.from(name).some((char) => char < ' ' || char === '\x7f') &&
        encodeURIComponent(name) === part;
    });
    if (valid && uri.startsWith(prefix)) {
      return '/' + encoded.join('/');
    }
  } catch {
    // Invalid UTF-8 and percent escapes are rejected with the same path-independent error.
  }
  throw new Error('Expected a canonical filer-relative seaweedfs:/// URI in each receipt.');
}

async function fetchRange(
  url: string, { eTag, size }: Receipt, offset: number, length: number, signal: AbortSignal,
): Promise<Uint8Array> {
  const end = offset + length - 1;
  const response = await fetch(url, {
    headers: { Range: `bytes=${offset}-${end}`, 'If-Match': eTag, 'Accept-Encoding': 'identity' },
    redirect: 'error', signal,
  });
  const headers = response.headers;
  const expected = `bytes ${offset}-${end}/${size}`;
  if (response.status !== 206 || !response.body || headers.get('etag') !== eTag ||
      headers.get('content-range') !== expected ||
      (headers.has('content-length') && headers.get('content-length') !== String(length)) ||
      (headers.has('content-encoding') && headers.get('content-encoding') !== 'identity')) {
    await response.body?.cancel();
    throw new Error('Unexpected filer response.');
  }
  const output = new Uint8Array(length);
  const reader = response.body.getReader();
  let written = 0;
  try {
    for (;;) {
      const { value, done } = await reader.read();
      if (done) {
        break;
      }
      output.set(value, written);
      written += value.byteLength;
    }
  } finally {
    await reader.cancel();
  }
  if (written !== length) {
    throw new Error('Incomplete filer range.');
  }
  return output;
}

function remoteFile(url: string, item: Receipt, context: DatasetContext): DatasetFile {
  return {
    size: item.size,
    ...(item.rows !== undefined && { expectedRows: item.rows }),
    async read(offset, length, signal) {
      const active = checkRange(context, item.size, offset, length, signal);
      if (length === 0) {
        return new Uint8Array();
      }
      try {
        const data = await fetchRange(url, item, offset, length, active);
        active.throwIfAborted();
        return data;
      } catch {
        active.throwIfAborted();
        throw new Error('Unable to read the pinned SeaweedFS version. Check the filer and refresh stale receipts.');
      }
    },
  };
}

export function remoteFiles(filerUrl: string, raw: unknown, format: Dataset['format']): Dataset['open'] {
  const base = filerBase(filerUrl);
  const parsed = z.array(receipt).min(1).max(256).safeParse(raw);
  if (!parsed.success || parsed.data.some((item) => item.format && item.format !== format)) {
    throw new Error('Provide 1 to 256 matching file receipts with a URI, byte count and quoted strong ETag.');
  }
  const sources = parsed.data.map((item) => ({ url: base + filerPath(item.uri), item }));
  const version = createHash('sha256').update(JSON.stringify(sources)).digest('hex');
  return async (context) => {
    context.signal.throwIfAborted();
    return { version, files: sources.map(({ url, item }) => remoteFile(url, item, context)) };
  };
}
