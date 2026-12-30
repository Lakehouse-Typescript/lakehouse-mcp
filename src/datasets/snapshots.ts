import { createHash } from 'node:crypto';
import { checkRange } from './files-range.js';
import type { Dataset, DatasetContext, DatasetFile } from './types.js';

/** The JSON receipt shared by OpenDAL and the S3 storage reader. */
export interface ObjectSnapshot {
  readonly store: string;
  readonly path: string;
  readonly size: number;
  readonly version: string | null;
  readonly etag: string | null;
}

export interface SnapshotSource {
  readonly size: number;
  readRange(offset: number, length: number, signal?: AbortSignal): Promise<Uint8Array>;
  close?(): Promise<void> | void;
}

export interface SnapshotReader {
  openSnapshot(snapshot: ObjectSnapshot, options: { signal: AbortSignal }): SnapshotSource | Promise<SnapshotSource>;
}

function capture({ store, path, size, version, etag }: ObjectSnapshot) {
  if (typeof store !== 'string' || !store || typeof path !== 'string' || !path ||
      !Number.isSafeInteger(size) || size < 0 ||
      (version !== null && (typeof version !== 'string' || !version.trim())) ||
      (etag !== null && (typeof etag !== 'string' || !/^"[\x21\x23-\x7e\x80-\xff]*"$/u.test(etag))) ||
      ((version === null || version === 'null') && etag === null)) {
    throw new Error('Each storage snapshot needs a file, a byte size and a version or strong ETag.');
  }
  // Preserve order and identity while excluding unrelated provider metadata.
  return Object.freeze({ store, path, size, version, etag });
}

function rangeFile(source: SnapshotSource, context: DatasetContext): DatasetFile {
  const size = source.size;
  return {
    size,
    async read(offset, length, signal) {
      const active = checkRange(context, size, offset, length, signal);
      try {
        const bytes = await source.readRange(offset, length, active);
        active.throwIfAborted();
        if (bytes instanceof Uint8Array && bytes.byteLength === length) {
          return bytes;
        }
      } catch {
        active.throwIfAborted();
      }
      throw new Error('Unable to read the pinned storage snapshot. Check the selected revision.');
    },
  };
}

async function release(sources: SnapshotSource[]) {
  const results = await Promise.allSettled(sources.map(async source => source.close?.()));
  if (results.some(result => result.status === 'rejected')) {
    throw new Error('Unable to close a storage snapshot.');
  }
}

/** Expose an ordered set of object snapshots. The application keeps ownership of the reader. */
export function snapshotDataset(
  name: string, format: Dataset['format'], reader: SnapshotReader, snapshots: readonly ObjectSnapshot[],
): Dataset {
  if (!snapshots.length || snapshots.length > 256) {
    throw new Error('Choose between 1 and 256 storage snapshots.');
  }
  const receipts = snapshots.map(capture);
  const version = createHash('sha256').update(JSON.stringify([format, receipts])).digest('hex');
  return {
    name, format,
    async open(context) {
      const { signal } = context;
      const sources: SnapshotSource[] = [];
      try {
        for (const receipt of receipts) {
          signal.throwIfAborted();
          const source = await reader.openSnapshot(receipt, { signal });
          sources.push(source);
          signal.throwIfAborted();
          if (source.size !== receipt.size) {
            throw new Error('Unexpected storage snapshot size.');
          }
        }
        return {
          version, files: sources.map(source => rangeFile(source, context)),
          close: () => release(sources),
        };
      } catch {
        try {
          await release(sources);
        } finally {
          signal.throwIfAborted();
        }
        throw new Error('Unable to open the pinned storage snapshot. Check the selected revision.');
      }
    },
  };
}
