export type Environment = Readonly<Record<string, string | undefined>>;

/** Server budgets shared by catalog, dataset and demo tools. */
export interface LakehouseMcpLimits {
  /** Operation deadline in milliseconds, 100–300,000. Defaults to 30,000. */
  readonly timeoutMs: number;
  /** Returned rows per query, 1–5,000. Defaults to 500. */
  readonly maxResultRows: number;
  /** Rows scanned per query, 1–5,000,000. Defaults to 100,000. */
  readonly maxScannedRows: number;
  /** Join comparisons per query, 1–10,000,000. Defaults to 1,000,000. */
  readonly maxJoinComparisons: number;
  /** Working memory in bytes, 1–256 MiB. Defaults to 32 MiB. */
  readonly maxWorkingMemoryBytes: number;
  /** Response size in bytes, 1,024–10,000,000. Defaults to 1,000,000. */
  readonly maxResponseBytes: number;
  /** SQL length in UTF-16 code units, 1,000–32,768. Defaults to 16,384. */
  readonly maxSqlLength: number;
}

/** Built-in limits for an embedded server using an empty environment. */
export const DEFAULT_MCP_LIMITS: LakehouseMcpLimits = Object.freeze({
  timeoutMs: 30_000,
  maxResultRows: 500,
  maxScannedRows: 100_000,
  maxJoinComparisons: 1_000_000,
  maxWorkingMemoryBytes: 32 * 1024 * 1024,
  maxResponseBytes: 1_000_000,
  maxSqlLength: 16_384,
});

type LimitKey = keyof LakehouseMcpLimits;
const ranges: Record<LimitKey, readonly [variable: string, minimum: number, maximum: number]> = {
  timeoutMs: ['LAKEHOUSE_MCP_TIMEOUT_MS', 100, 300_000],
  maxResultRows: ['LAKEHOUSE_MCP_MAX_RESULT_ROWS', 1, 5_000],
  maxScannedRows: ['LAKEHOUSE_MCP_MAX_SCANNED_ROWS', 1, 5_000_000],
  maxJoinComparisons: ['LAKEHOUSE_MCP_MAX_JOIN_COMPARISONS', 1, 10_000_000],
  maxWorkingMemoryBytes: ['LAKEHOUSE_MCP_MAX_WORKING_MEMORY_BYTES', 1024 * 1024, 256 * 1024 * 1024],
  maxResponseBytes: ['LAKEHOUSE_MCP_MAX_RESPONSE_BYTES', 1_024, 10_000_000],
  maxSqlLength: ['LAKEHOUSE_MCP_MAX_SQL_LENGTH', 1_000, 32_768],
};

const limitKeys = Object.keys(ranges) as LimitKey[];

/** Take one reading of each budget and keep connection details out of the public snapshot. */
export function captureServerConfig<Config extends LakehouseMcpLimits>(options: Config) {
  const config = { ...options };
  const limits = { ...DEFAULT_MCP_LIMITS };
  for (const key of limitKeys) {
    // The spread has already read enumerable getters. Class getters live on the prototype.
    limits[key] = Object.hasOwn(config, key) ? config[key] : options[key];
  }
  return { config: Object.assign(config, limits), limits: Object.freeze(limits) };
}

/** Apply numeric overrides first, then environment values and built-in defaults. */
export function resolveMcpLimits(
  overrides: Partial<LakehouseMcpLimits> = {}, environment: Environment = {},
): LakehouseMcpLimits {
  if (!overrides || typeof overrides !== 'object' || Array.isArray(overrides)) {
    throw new TypeError('MCP limits must be an options object.');
  }
  for (const key of Object.keys(overrides)) {
    if (!Object.hasOwn(ranges, key)) {
      throw new TypeError(`Unknown MCP limit: ${key}.`);
    }
  }

  const limits = { ...DEFAULT_MCP_LIMITS };
  for (const key of limitKeys) {
    const [variable, minimum, maximum] = ranges[key];
    const override = overrides[key];
    const raw = override === undefined ? environment[variable]?.trim() : undefined;
    if (override === undefined && !raw) {
      continue;
    }
    const value = override === undefined ? Number(raw) : override;
    if (!Number.isSafeInteger(value) || value < minimum || value > maximum) {
      const name = override === undefined ? variable : key;
      const message = `${name} must be an integer from ${minimum} to ${maximum}.`;
      throw override === undefined ? new Error(message) : new RangeError(message);
    }
    limits[key] = value;
  }
  return Object.freeze(limits);
}
