import type { TableProvider } from 'iceberg-sql';
import { datasetName, type Dataset, type DatasetContext } from './types.js';
import { openArrow } from './arrow.js';
import { openParquet } from './parquet.js';

export interface DatasetSelection {
  dataset: string;
  version?: string | undefined;
}

export interface DatasetView {
  dataset: string;
  format: Dataset['format'];
  version: string;
  sizeBytes: bigint;
  rowCount: bigint;
  fileCount: number;
  provider: TableProvider;
}

export function checkVersion(selection: DatasetSelection, version: string) {
  if (selection.version !== undefined && selection.version !== version) {
    throw new Error('Dataset version changed. Describe the dataset and restart the read.');
  }
}

export function indexDatasets(datasets: readonly Dataset[]) {
  const entries = new Map<string, Dataset>();
  for (const dataset of datasets) {
    if (!datasetName.test(dataset.name) || entries.has(dataset.name)) {
      throw new Error('Choose unique, valid dataset names.');
    }
    if (!['arrow', 'parquet'].includes(dataset.format) || (dataset.description?.length ?? 0) > 1024) {
      throw new Error('Choose a supported dataset format and a description up to 1024 characters.');
    }
    entries.set(dataset.name, dataset);
  }
  return entries;
}

export function datasetRegistry(datasets: readonly Dataset[]) {
  const entries = indexDatasets(datasets);
  const listing = Array.from(entries.values(), ({ name, format, description }) =>
    ({ name, format, ...(description !== undefined && { description }) }));

  async function withDataset<T>(
    selection: DatasetSelection, context: DatasetContext, run: (view: DatasetView) => Promise<T>,
  ): Promise<T> {
    context.signal.throwIfAborted();
    const dataset = entries.get(selection.dataset);
    if (!dataset) {
      throw new Error('Unknown dataset. Choose a name from list_datasets.');
    }
    const opened = await dataset.open(context);
    try {
      const { version, files } = opened;
      if (!version || version.length > 256 || !files.length || files.length > 256) {
        throw new Error('Expected a dataset version and between 1 and 256 files.');
      }
      checkVersion(selection, version);
      let sizeBytes = 0n;
      for (const file of files) {
        if (!Number.isSafeInteger(file.size) || file.size < 0) {
          throw new Error('Invalid dataset file size.');
        }
        sizeBytes += BigInt(file.size);
      }
      const read = dataset.format === 'parquet' ? openParquet : openArrow;
      const { provider, rowCount } = await read(files, context);
      context.signal.throwIfAborted();
      return await run({
        dataset: dataset.name, format: dataset.format, version, sizeBytes, rowCount, fileCount: files.length, provider,
      });
    } finally {
      await opened.close?.();
    }
  }
  return { listing, withDataset };
}
