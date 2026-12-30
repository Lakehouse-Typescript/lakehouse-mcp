import type { DatasetContext } from './types.js';

export function checkRange(
  context: DatasetContext, size: number, offset: number, length: number, signal?: AbortSignal,
): AbortSignal {
  const active = signal && signal !== context.signal
    ? AbortSignal.any([context.signal, signal]) : context.signal;
  active.throwIfAborted();
  if (!Number.isSafeInteger(offset) || !Number.isSafeInteger(length) || offset < 0 || length < 0 ||
      length > size - offset || length > context.maxWorkingMemoryBytes) {
    throw new RangeError('Dataset byte range exceeds file or memory limits.');
  }
  return active;
}
