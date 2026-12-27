import type { CallToolResult } from '@modelcontextprotocol/server';
import { ResponseSizeError } from './error-definitions.js';


export { ResponseSizeError } from './error-definitions.js';

export function jsonValue(value: unknown, seen = new WeakSet<object>()): unknown {
  if (value === null || typeof value === 'string' || typeof value === 'boolean') {
    return value;
  }
  if (typeof value === 'bigint') {
    return value.toString();
  }
  if (typeof value === 'number') {
    return Number.isFinite(value) ? value : String(value);
  }
  if (typeof value === 'undefined') {
    return null;
  }
  if (typeof value === 'function' || typeof value === 'symbol') {
    return String(value);
  }
  if (value instanceof Date) {
    return value.toISOString();
  }
  if (value instanceof Uint8Array) {
    return { encoding: 'base64', data: Buffer.from(value).toString('base64') };
  }
  if (typeof value !== 'object') {
    return String(value);
  }
  if (seen.has(value)) {
    return '[Circular]';
  }
  seen.add(value);

  let result: unknown;
  if (Array.isArray(value)) {
    result = value.map((item) => jsonValue(item, seen));
  } else if (value instanceof Map) {
    result = {
      entries: Array.from(value, ([key, item]) => {
        return [jsonValue(key, seen), jsonValue(item, seen)];
      }),
    };
  } else if (value instanceof Set) {
    result = Array.from(value, (item) => jsonValue(item, seen));
  } else {
    result = Object.fromEntries(
      Object.entries(value).map(([key, item]) => [
        key,
        jsonValue(item, seen),
      ]),
    );
  }
  seen.delete(value);
  return result;
}

function asRecord(value: unknown): Record<string, unknown> {
  if (value && typeof value === 'object' && !Array.isArray(value)) {
    return value as Record<string, unknown>;
  }
  return { data: value };
}

export class ResponseBudget {
  readonly #maxBytes: number;
  #bytes = 0;

  constructor(maxBytes: number) {
    this.#maxBytes = maxBytes;
  }

  add<T>(value: T): T {
    const json = JSON.stringify(jsonValue(value));
    this.#bytes += Buffer.byteLength(json, 'utf8');
    if (this.#bytes > this.#maxBytes) {
      throw new ResponseSizeError(this.#maxBytes);
    }
    return value;
  }
}

export function fitResult(structuredContent: Record<string, unknown>, maxBytes: number): CallToolResult | undefined {
  const text = JSON.stringify(structuredContent, null, 2);
  const response = {
    content: [{ type: 'text' as const, text }],
    structuredContent,
  };
  return Buffer.byteLength(JSON.stringify(response), 'utf8') <= maxBytes ? response : undefined;
}

export function successResult(data: unknown, maxBytes: number): CallToolResult {
  const response = fitResult(asRecord(jsonValue(data)), maxBytes);
  if (!response) throw new ResponseSizeError(maxBytes);
  return response;
}

export function safeErrorMessage(
  error: unknown,
  secrets: readonly string[],
): string {
  const raw = error instanceof Error
    ? `${error.name}: ${error.message}`
    : String(error);
  let message = raw;
  for (const secret of secrets) {
    if (secret) {
      message = message.split(secret).join('[redacted]');
    }
  }
  return message.slice(0, 2_000);
}

export function errorResult(
  error: unknown,
  secrets: readonly string[],
  maxBytes: number,
): CallToolResult {
  let message = safeErrorMessage(error, secrets);
  while (true) {
    const response: CallToolResult = {
      content: [{ type: 'text', text: message }],
      structuredContent: { error: message },
      isError: true,
    };
    if (Buffer.byteLength(JSON.stringify(response), 'utf8') <= maxBytes) {
      return response;
    }
    if (message.length === 0) {
      const fallback = 'The request failed.';
      return {
        content: [{ type: 'text', text: fallback }],
        structuredContent: { error: fallback },
        isError: true,
      };
    }
    message = message.slice(0, Math.floor(message.length / 2));
  }
}
