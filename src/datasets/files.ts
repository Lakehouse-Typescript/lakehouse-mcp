import { createHash } from 'node:crypto';
import { constants, type BigIntStats } from 'node:fs';
import { open, stat, type FileHandle } from 'node:fs/promises';
import { dirname, resolve } from 'node:path';
import * as z from 'zod/v4';
import { checkRange } from './files-range.js';
import { datasetName, type Dataset, type DatasetContext, type DatasetFile, type DatasetFiles, type DatasetReceipt } from './types.js';
import { remoteFiles } from './files-remote.js';

const fileName = z.string().min(1).refine((name) => !name.includes('\0'));
const fields = {
  name: z.string().regex(datasetName),
  format: z.enum(['parquet', 'arrow']),
  description: z.string().max(1024).optional(),
};
const manifest = z.strictObject({
  datasets: z.array(z.union([
    z.strictObject({ ...fields, files: z.array(fileName).min(1).max(256) }),
    z.strictObject({ ...fields, receipts: fileName, filerUrl: z.string().min(1) }),
  ])).min(1),
});

async function readBytes(handle: FileHandle, offset: number, length: number, signal?: AbortSignal) {
  const bytes = new Uint8Array(length);
  let position = 0;
  while (position < length) {
    signal?.throwIfAborted();
    const result = await handle.read(bytes, position, length - position, offset + position);
    if (!result.bytesRead) {
      throw new Error('Incomplete file read.');
    }
    position += result.bytesRead;
  }
  return bytes;
}

async function loadJson(path: string, label: string): Promise<unknown> {
  try {
    const handle = await open(path, constants.O_RDONLY | constants.O_NONBLOCK);
    try {
      const info = await handle.stat();
      const { size } = info;
      if (size <= 4 * 1024 * 1024 && info.isFile()) {
        return JSON.parse(new TextDecoder('utf-8', { fatal: true }).decode(await readBytes(handle, 0, size)));
      }
    } finally {
      await handle.close();
    }
  } catch {
    // Paths, source bytes and JSON snippets belong to the operator.
  }
  throw new Error(`Could not load ${label}. Use a UTF-8 JSON file up to 4 MiB.`);
}

function identity(info: BigIntStats): string {
  return [info.dev, info.ino, info.size, info.mtimeNs, info.ctimeNs].join(':');
}

function localFile(
  path: string, handle: FileHandle, info: BigIntStats, context: DatasetContext,
): DatasetFile {
  const initial = identity(info);
  const size = Number(info.size);
  return {
    size,
    async read(offset, length, signal) {
      const active = checkRange(context, size, offset, length, signal);
      try {
        const bytes = await readBytes(handle, offset, length, active);
        const current = await stat(path, { bigint: true });
        active.throwIfAborted();
        if (identity(current) === initial) {
          return bytes;
        }
      } catch {
        active.throwIfAborted();
      }
      throw new Error('The dataset file changed or could not be read. Reopen the dataset.');
    },
  };
}

async function openLocal(paths: string[], context: DatasetContext): Promise<DatasetFiles> {
  const handles: FileHandle[] = [];
  const files: DatasetFile[] = [];
  const version = createHash('sha256');
  const close = async () => {
    await Promise.all(handles.map((handle) => handle.close()));
  };
  try {
    for (const path of paths) {
      context.signal.throwIfAborted();
      const handle = await open(path, constants.O_RDONLY | constants.O_NONBLOCK);
      handles.push(handle);
      const info = await handle.stat({ bigint: true });
      if (!info.isFile() || info.size > Number.MAX_SAFE_INTEGER) {
        throw new Error('Expected a regular file with a safe byte length.');
      }
      version.update(JSON.stringify([path, identity(info)]));
      files.push(localFile(path, handle, info, context));
    }
    context.signal.throwIfAborted();
    return { files, version: version.digest('hex'), close };
  } catch {
    await close();
    context.signal.throwIfAborted();
    throw new Error('Could not open a local dataset file. Check the configured files.');
  }
}

/** Pin an ordered set of SeaweedFS file references or Omnigent publication receipts. */
export function seaweedDataset(
  name: string, format: Dataset['format'], filerUrl: string, receipts: readonly DatasetReceipt[],
): Dataset {
  return { name, format, open: remoteFiles(filerUrl, receipts, format) };
}

/** Resolve trusted operator configuration once. Tools select only a named dataset. */
export async function loadDatasets(path: string): Promise<Dataset[]> {
  const base = dirname(resolve(path));
  const parsed = manifest.safeParse(await loadJson(path, 'the dataset manifest'));
  if (!parsed.success) {
    throw new Error('Invalid dataset manifest. Provide a name, format and files or a filer URL with receipts.');
  }
  const datasets: Dataset[] = [];
  for (const item of parsed.data.datasets) {
    const { name, format, description } = item;
    const common = { name, format, ...(description !== undefined && { description }) };
    if ('files' in item) {
      const paths = item.files.map((file) => resolve(base, file));
      datasets.push({ ...common, open: (context) => openLocal(paths, context) });
    } else {
      const receipts = await loadJson(resolve(base, item.receipts), 'the dataset receipts');
      datasets.push({ ...common, open: remoteFiles(item.filerUrl, receipts, format) });
    }
  }
  return datasets;
}
