import type { RangeFile } from 'parquet-typescript';

export const datasetName = /^[A-Za-z_][A-Za-z0-9_-]{0,127}$/;

export interface DatasetReceipt {
  readonly uri: string;
  readonly size: number;
  readonly eTag: string;
  readonly rows?: number;
  readonly format?: string;
  readonly sha256?: string;
}

export interface DatasetContext {
  readonly signal: AbortSignal;
  readonly maxWorkingMemoryBytes: number;
  readonly maxScannedRows: number;
}

export interface DatasetFile extends RangeFile {
  /** Optional per-file row count from a publication receipt. */
  readonly expectedRows?: number;
}

export interface DatasetFiles {
  /** Opaque identity of this ordered collection of file versions. */
  readonly version: string;
  readonly files: readonly DatasetFile[];
  close?(): Promise<void> | void;
}

export interface Dataset {
  readonly name: string;
  readonly format: 'parquet' | 'arrow';
  readonly description?: string;
  /** Open one consistent view. The server closes it at the end of the operation. */
  open(context: DatasetContext): Promise<DatasetFiles>;
}
