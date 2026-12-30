import { createHash } from 'node:crypto';
import { checkRange } from './files-range.js';
import type { Dataset } from './types.js';

/** Capture an immutable copy of an ordered set of Parquet or Arrow IPC buffers. */
export function bufferDataset(
  name: string, format: Dataset['format'], input: Uint8Array | readonly Uint8Array[],
): Dataset {
  const parts = input instanceof Uint8Array ? [input] : input;
  if (!parts.length || parts.length > 256) {
    throw new Error('Choose between 1 and 256 dataset buffers.');
  }
  const hash = createHash('sha256').update(format);
  const buffers = parts.map(part => {
    const bytes = new Uint8Array(part);
    hash.update(String(bytes.byteLength) + ':').update(bytes);
    return bytes;
  });
  const version = hash.digest('hex');
  return {
    name, format,
    async open(context) {
      context.signal.throwIfAborted();
      const files = buffers.map(bytes => ({
        size: bytes.byteLength,
        async read(offset: number, length: number, signal?: AbortSignal) {
          checkRange(context, bytes.byteLength, offset, length, signal);
          return bytes.slice(offset, offset + length);
        },
      }));
      return { version, files };
    },
  };
}
