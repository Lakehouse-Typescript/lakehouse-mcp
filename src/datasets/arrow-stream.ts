import * as arrow from 'arrow-typescript';
import {
  createIPCMessageReader, readIPCStream,
  type IPCReadOptions, type IPCRangeSource, type RecordBatch, type Schema,
} from 'arrow-typescript';

// Older Arrow installations expose the sequential reader only.
type RangeStreamReader = (
  input: IPCRangeSource,
  options: IPCReadOptions & { maxProjectedBytes: number; signal: AbortSignal },
) => Promise<{
  sourceSchema: Schema;
  batches: AsyncIterable<RecordBatch>;
  close(): Promise<void>;
}>;
const openRanges = (arrow as { openIPCRangeStream?: RangeStreamReader }).openIPCRangeStream;
export const supportsRangeStreams = typeof openRanges === 'function';

function bounded(input: IPCRangeSource, options: IPCReadOptions, limit: number, signal: AbortSignal) {
  // A large body can contain a tiny projection. Cap only the encoded buffers that are fetched.
  return { ...options, maxBodyBytes: input.size, maxProjectedBytes: limit, signal };
}

// Read the stream schema separately so streams with no record batches retain their types.
async function streamSchema(input: IPCRangeSource, prefix: Uint8Array, limit: number) {
  const view = new DataView(prefix.buffer, prefix.byteOffset, prefix.byteLength);
  const first = view.getInt32(0, true);
  const length = first === -1 ? view.getInt32(4, true) : first;
  if (length <= 0 || length > limit) {
    throw new RangeError('Invalid Arrow schema length or metadata limit exceeded.');
  }
  const header = await input.readAt(first === -1 ? 8 : 4, length);
  const reader = createIPCMessageReader({ maxMetadataBytes: limit, maxBodyBytes: 0 });
  reader.read(header, new Uint8Array());
  if (!reader.schema) {
    throw new Error('Arrow stream is missing its schema.');
  }
  return reader.schema;
}

async function* chunks(input: IPCRangeSource, limit: number) {
  const size = Math.min(limit, 64 * 1024);
  for (let offset = 0; offset < input.size; offset += size) {
    yield await input.readAt(offset, Math.min(size, input.size - offset));
  }
}

export async function inspectStream(
  input: IPCRangeSource, prefix: Uint8Array, limits: IPCReadOptions, limit: number, signal: AbortSignal,
) {
  const options = { ...limits, columns: [] };
  const stream = openRanges && await openRanges(input, bounded(input, options, limit, signal));
  try {
    const schema = stream?.sourceSchema ?? await streamSchema(input, prefix, limit);
    const batches = stream?.batches ?? readIPCStream(chunks(input, limit), options);
    let rows = 0n;
    for await (const batch of batches) {
      signal.throwIfAborted();
      rows += BigInt(batch.numRows);
    }
    return { schema, rows };
  } finally {
    await stream?.close();
  }
}

export async function* streamBatches(
  input: IPCRangeSource, options: IPCReadOptions, limit: number, signal: AbortSignal,
) {
  if (!openRanges) {
    yield* readIPCStream(chunks(input, limit), options);
    return;
  }
  const stream = await openRanges(input, bounded(input, options, limit, signal));
  try {
    yield* stream.batches;
  } finally {
    await stream.close();
  }
}
