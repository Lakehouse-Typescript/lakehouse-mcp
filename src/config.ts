import type {
  RestAccessDelegation,
  RestAzureOptions,
  RestGcsOptions,
  RestOAuth2Options,
  RestS3Options,
} from 'iceberg-typescript/rest';
import type { Dataset } from './datasets/types.js';

type LakehouseMcpCatalogType = 'rest' | 'aws-glue' | 'datasets';

export interface LakehouseMcpConfig {
  readonly catalogType: LakehouseMcpCatalogType;
  readonly datasets?: readonly Dataset[];
  readonly catalogUrl?: string;
  /** Custom REST transport for embedded catalogs. */
  readonly catalogFetch?: typeof fetch;
  readonly awsRegion?: string;
  readonly warehouse?: string;
  readonly token?: string | (() => string | Promise<string>);
  readonly oauth2?: RestOAuth2Options;
  readonly headers?: Record<string, string>;
  readonly accessDelegation?: RestAccessDelegation;
  readonly s3?: Pick<RestS3Options, 'endpoint' | 'pathStyle' | 'region' | 'credentials'>;
  readonly gcs?: Pick<RestGcsOptions, 'endpoint' | 'token' | 'userProject'>;
  readonly azure?: Pick<RestAzureOptions, 'credentials'>;
  readonly allowLocalFileIO: boolean;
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
  readonly secrets: readonly string[];
}

type Environment = Readonly<Record<string, string | undefined>>;
type StorageProvider = 'auto' | 's3' | 'gcs' | 'azure' | 'multi';

function optionalText(environment: Environment, name: string): string | undefined {
  const value = environment[name]?.trim();
  return value ? value : undefined;
}

function hasHeaderControlCharacters(value: string): boolean {
  for (const character of value) {
    const code = character.charCodeAt(0);
    if ((code < 0x20 && code !== 0x09) || code === 0x7f) {
      return true;
    }
  }
  return false;
}

function booleanValue(
  environment: Environment,
  name: string,
  fallback = false,
): boolean {
  const value = optionalText(environment, name)?.toLowerCase();
  if (value === undefined) {
    return fallback;
  }
  if (value === 'true' || value === '1') {
    return true;
  }
  if (value === 'false' || value === '0') {
    return false;
  }
  throw new Error(`${name} must be true or false.`);
}

function integerValue(
  environment: Environment,
  name: string,
  fallback: number,
  minimum: number,
  maximum: number,
): number {
  const raw = optionalText(environment, name);
  if (raw === undefined) {
    return fallback;
  }
  const value = Number(raw);
  if (!Number.isSafeInteger(value) || value < minimum || value > maximum) {
    throw new Error(`${name} must be an integer from ${minimum} to ${maximum}.`);
  }
  return value;
}

function httpUrl(value: string, name: string): URL {
  let url: URL;
  try {
    url = new URL(value);
  } catch {
    throw new Error(`${name} must be a valid HTTP or HTTPS URL.`);
  }
  if (url.protocol !== 'http:' && url.protocol !== 'https:') {
    throw new Error(`${name} must use HTTP or HTTPS.`);
  }
  if (url.username || url.password || url.hash) {
    throw new Error(`${name} must not contain credentials or a fragment.`);
  }
  return url;
}

function headerMap(environment: Environment, name: string): Record<string, string> | undefined {
  const raw = optionalText(environment, name);
  if (raw === undefined) {
    return undefined;
  }

  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch {
    throw new Error(`${name} must be a JSON object of string header values.`);
  }
  if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
    throw new Error(`${name} must be a JSON object of string header values.`);
  }

  const headers: Record<string, string> = {};
  const normalizedNames = new Set<string>();
  for (const [key, value] of Object.entries(parsed)) {
    if (!/^[!#$%&'*+.^_`|~0-9A-Za-z-]+$/.test(key) || typeof value !== 'string') {
      throw new Error(`${name} must contain valid HTTP header names and string values.`);
    }
    const normalizedName = key.toLowerCase();
    if (normalizedNames.has(normalizedName)) {
      throw new Error(`${name} must not contain duplicate header names.`);
    }
    normalizedNames.add(normalizedName);
    if (hasHeaderControlCharacters(value)) {
      throw new Error(`${name} header values must not contain control characters.`);
    }
    headers[key] = value;
  }
  return Object.keys(headers).length > 0 ? headers : undefined;
}

function accessDelegation(
  environment: Environment,
): LakehouseMcpConfig['accessDelegation'] {
  const value = optionalText(environment, 'ICEBERG_ACCESS_DELEGATION')?.toLowerCase();
  if (value === undefined || value === 'auto') {
    return undefined;
  }
  if (value === 'none') {
    return false;
  }
  if (value === 'remote-signing' || value === 'vended-credentials') {
    return value;
  }
  throw new Error(
    'ICEBERG_ACCESS_DELEGATION must be auto, none, remote-signing, or vended-credentials.',
  );
}

function configuredStorageProvider(environment: Environment): StorageProvider {
  const value = optionalText(environment, 'ICEBERG_STORAGE_PROVIDER')?.toLowerCase();
  if (
    value === undefined ||
    value === 'auto' ||
    value === 's3' ||
    value === 'gcs' ||
    value === 'azure' ||
    value === 'multi'
  ) {
    return value ?? 'auto';
  }
  throw new Error(
    'ICEBERG_STORAGE_PROVIDER must be auto, s3, gcs, azure, or multi.',
  );
}

function configuredCatalogType(environment: Environment): LakehouseMcpCatalogType {
  const value = optionalText(environment, 'ICEBERG_CATALOG_TYPE')?.toLowerCase();
  if (value === undefined || value === 'rest') {
    return 'rest';
  }
  if (value === 'aws-glue') {
    return value;
  }
  throw new Error('ICEBERG_CATALOG_TYPE must be rest or aws-glue.');
}

function createSecretRegistry(initialSecrets: readonly string[]) {
  const secrets = Array.from(new Set(initialSecrets.filter(Boolean)));
  const configuredSecrets = new Set(secrets);
  const recentSecrets: string[] = [];

  return {
    secrets,
    remember(secret: string): void {
      if (!secret || configuredSecrets.has(secret)) {
        return;
      }

      const recentIndex = recentSecrets.indexOf(secret);
      if (recentIndex >= 0) {
        recentSecrets.splice(recentIndex, 1);
      } else {
        secrets.push(secret);
      }
      recentSecrets.push(secret);

      while (recentSecrets.length > 32) {
        const expired = recentSecrets.shift();
        if (expired) {
          const secretIndex = secrets.indexOf(expired);
          if (secretIndex >= 0) {
            secrets.splice(secretIndex, 1);
          }
        }
      }
    },
  };
}

function awsCredentials(remember: (secret: string) => void) {
  const load = async () => (await import('@aws-sdk/credential-provider-node')).defaultProvider();
  let provider: ReturnType<typeof load> | undefined;
  return async () => {
    try {
      provider ??= load();
      const credentials = await (await provider)();
      remember(credentials.accessKeyId);
      remember(credentials.secretAccessKey);
      if (credentials.sessionToken) remember(credentials.sessionToken);
      return credentials;
    } catch (error) {
      if (isMissingModule(error)) {
        throw new Error('Install @aws-sdk/credential-provider-node to use AWS application credentials.');
      }
      throw new Error('AWS authentication could not obtain S3 credentials.');
    }
  };
}

function googleAccessToken(rememberSecret: (secret: string) => void): () => Promise<string> {
  let tokenSource: Promise<() => Promise<string>> | undefined;
  return async () => {
    try {
      tokenSource ??= (async () => {
        const { GoogleAuth } = await import('google-auth-library');
        const client = await new GoogleAuth({
          scopes: ['https://www.googleapis.com/auth/cloud-platform'],
        }).getClient();
        return async () => {
          const result = await client.getAccessToken();
          if (!result.token) {
            throw new Error('No access token was returned.');
          }
          rememberSecret(result.token);
          return result.token;
        };
      })();
      return await (await tokenSource)();
    } catch (error) {
      if (isMissingModule(error)) {
        throw new Error('Install google-auth-library to use Google Cloud application default credentials.');
      }
      throw new Error(
        'Google Cloud authentication could not obtain an access token.',
      );
    }
  };
}

function azureAccessToken(
  rememberSecret: (secret: string) => void,
): NonNullable<RestAzureOptions['credentials']> {
  let tokenSource: Promise<() => Promise<{ token: string }>> | undefined;
  return async () => {
    try {
      tokenSource ??= (async () => {
        const { DefaultAzureCredential } = await import('@azure/identity');
        const credential = new DefaultAzureCredential();
        return async () => {
          const result = await credential.getToken(
            'https://storage.azure.com/.default',
          );
          if (!result?.token) {
            throw new Error('No access token was returned.');
          }
          rememberSecret(result.token);
          return { token: result.token };
        };
      })();
      return await (await tokenSource)();
    } catch (error) {
      if (isMissingModule(error)) {
        throw new Error('Install @azure/identity to use Azure application default credentials.');
      }
      throw new Error(
        'Azure authentication could not obtain a storage access token.',
      );
    }
  };
}

function isMissingModule(error: unknown): boolean {
  return error instanceof Error && 'code' in error && error.code === 'ERR_MODULE_NOT_FOUND';
}

function localHost(hostname: string): boolean {
  const host = hostname.toLowerCase().replace(/^\[|\]$/g, '');
  return (
    host === 'localhost' ||
    host === '::1' ||
    /^127\.\d+\.\d+\.\d+$/.test(host)
  );
}

export function loadConfig(environment: Environment = process.env): LakehouseMcpConfig {
  const catalogType = configuredCatalogType(environment);
  const catalogUrlValue = optionalText(environment, 'ICEBERG_CATALOG_URL');
  const awsRegion = optionalText(environment, 'ICEBERG_AWS_REGION') ??
    optionalText(environment, 'AWS_REGION') ??
    optionalText(environment, 'AWS_DEFAULT_REGION');
  const warehouse = optionalText(environment, 'ICEBERG_WAREHOUSE');
  if (catalogType === 'rest' && !catalogUrlValue) {
    throw new Error('ICEBERG_CATALOG_URL is required for REST catalogs.');
  }
  if (catalogType === 'aws-glue') {
    if (!awsRegion) {
      throw new Error(
        'ICEBERG_AWS_REGION, AWS_REGION, or AWS_DEFAULT_REGION is required for AWS Glue.',
      );
    }
    if (!warehouse) {
      throw new Error('ICEBERG_WAREHOUSE is required for AWS Glue.');
    }
    if (!/^[a-z]{2}(?:-[a-z0-9]+)+-\d+$/.test(awsRegion)) {
      throw new Error('ICEBERG_AWS_REGION must be a valid AWS region.');
    }
  }
  const catalogUrl = catalogUrlValue
    ? httpUrl(catalogUrlValue, 'ICEBERG_CATALOG_URL')
    : undefined;
  const allowInsecureHttp = booleanValue(environment, 'ICEBERG_ALLOW_INSECURE_HTTP');
  if (
    catalogUrl?.protocol === 'http:' &&
    !localHost(catalogUrl.hostname) &&
    !allowInsecureHttp
  ) {
    throw new Error(
      'Remote catalogs use HTTPS. Set ICEBERG_ALLOW_INSECURE_HTTP=true for a trusted HTTP endpoint.',
    );
  }

  const token = optionalText(environment, 'ICEBERG_TOKEN');
  const tokenUrlValue = optionalText(environment, 'ICEBERG_OAUTH_TOKEN_URL');
  const clientId = optionalText(environment, 'ICEBERG_CLIENT_ID');
  const clientSecret = optionalText(environment, 'ICEBERG_CLIENT_SECRET');
  const oauthScope = optionalText(environment, 'ICEBERG_OAUTH_SCOPE');
  const oauthAudience = optionalText(environment, 'ICEBERG_OAUTH_AUDIENCE');
  const oauthResource = optionalText(environment, 'ICEBERG_OAUTH_RESOURCE');
  const oauthClientAuth = optionalText(environment, 'ICEBERG_OAUTH_CLIENT_AUTH');
  const configuredProvider = configuredStorageProvider(environment);
  const headers = headerMap(environment, 'ICEBERG_CATALOG_HEADERS');
  const tokenHeaders = headerMap(environment, 'ICEBERG_OAUTH_TOKEN_HEADERS');
  const configuredDelegation = accessDelegation(environment);
  if (
    oauthClientAuth !== undefined &&
    oauthClientAuth !== 'client_secret_basic' &&
    oauthClientAuth !== 'client_secret_post'
  ) {
    throw new Error(
      'ICEBERG_OAUTH_CLIENT_AUTH must be client_secret_basic or client_secret_post.',
    );
  }
  const hasOAuthSettings =
    tokenUrlValue !== undefined ||
    clientId !== undefined ||
    clientSecret !== undefined ||
    oauthScope !== undefined ||
    oauthAudience !== undefined ||
    oauthResource !== undefined ||
    oauthClientAuth !== undefined ||
    tokenHeaders !== undefined;

  if (catalogType === 'aws-glue' && (token || hasOAuthSettings)) {
    throw new Error('AWS Glue uses the AWS credential chain for catalog authentication.');
  }
  const delegation = catalogType === 'aws-glue' && configuredDelegation === undefined
    ? 'vended-credentials'
    : configuredDelegation;

  if (token && hasOAuthSettings) {
    throw new Error('Choose ICEBERG_TOKEN or the OAuth2 settings.');
  }
  if (token && /[\r\n]/.test(token)) {
    throw new Error('ICEBERG_TOKEN must not contain line breaks.');
  }
  if (
    hasOAuthSettings &&
    (!tokenUrlValue || !clientId || !clientSecret)
  ) {
    throw new Error(
      'OAuth2 uses ICEBERG_OAUTH_TOKEN_URL, ICEBERG_CLIENT_ID, and ICEBERG_CLIENT_SECRET together.',
    );
  }

  let oauth2: RestOAuth2Options | undefined;
  if (tokenUrlValue && clientId && clientSecret) {
    const tokenUrl = httpUrl(tokenUrlValue, 'ICEBERG_OAUTH_TOKEN_URL');
    if (tokenUrl.protocol === 'http:' && !localHost(tokenUrl.hostname)) {
      throw new Error(
        'Remote identity providers use HTTPS.',
      );
    }
    oauth2 = {
      tokenUrl: tokenUrl.href,
      clientId,
      clientSecret,
      ...(oauthScope && { scope: oauthScope }),
      ...(oauthAudience && { audience: oauthAudience }),
      ...(oauthResource && { resource: oauthResource }),
      ...(oauthClientAuth && { clientAuth: oauthClientAuth }),
      ...(tokenHeaders && { tokenHeaders }),
    };
  }

  const s3EndpointValue = optionalText(environment, 'ICEBERG_S3_ENDPOINT');
  const s3Endpoint = s3EndpointValue
    ? httpUrl(s3EndpointValue, 'ICEBERG_S3_ENDPOINT')
    : undefined;
  if (
    s3Endpoint?.protocol === 'http:' &&
    !localHost(s3Endpoint.hostname) &&
    !allowInsecureHttp
  ) {
    throw new Error(
      'Remote object storage uses HTTPS. Set ICEBERG_ALLOW_INSECURE_HTTP=true for a trusted HTTP endpoint.',
    );
  }
  const s3Region = optionalText(environment, 'ICEBERG_S3_REGION');
  const s3PathStyle = optionalText(environment, 'ICEBERG_S3_PATH_STYLE') === undefined
    ? undefined
    : booleanValue(environment, 'ICEBERG_S3_PATH_STYLE');
  const s3Options: NonNullable<LakehouseMcpConfig['s3']> = {
    ...(s3Endpoint && { endpoint: s3Endpoint.href }),
    ...(s3Region && { region: s3Region }),
    ...(s3PathStyle !== undefined && { pathStyle: s3PathStyle }),
  };

  const gcsEndpointValue = optionalText(environment, 'ICEBERG_GCS_ENDPOINT');
  const gcsEndpoint = gcsEndpointValue
    ? httpUrl(gcsEndpointValue, 'ICEBERG_GCS_ENDPOINT')
    : undefined;
  if (
    gcsEndpoint?.protocol === 'http:' &&
    !localHost(gcsEndpoint.hostname) &&
    !allowInsecureHttp
  ) {
    throw new Error(
      'Remote object storage uses HTTPS. Set ICEBERG_ALLOW_INSECURE_HTTP=true for a trusted HTTP endpoint.',
    );
  }
  const gcsToken = optionalText(environment, 'ICEBERG_GCS_TOKEN');
  for (const [name, value] of [
    ['ICEBERG_GCS_TOKEN', gcsToken],
    ['ICEBERG_AZURE_TOKEN', optionalText(environment, 'ICEBERG_AZURE_TOKEN')],
    ['ICEBERG_AZURE_SAS_TOKEN', optionalText(environment, 'ICEBERG_AZURE_SAS_TOKEN')],
  ] as const) {
    if (value && /[\r\n]/.test(value)) {
      throw new Error(`${name} must not contain line breaks.`);
    }
  }
  const gcsUserProject = optionalText(environment, 'ICEBERG_GCS_USER_PROJECT');
  const useGoogleAuth = booleanValue(
    environment,
    'ICEBERG_GCP_USE_ADC',
    catalogUrl?.hostname === 'biglake.googleapis.com',
  );
  const useOneLakeCatalog = catalogUrl?.hostname.endsWith('.fabric.microsoft.com') ?? false;
  const useGcs =
    catalogUrl?.hostname === 'biglake.googleapis.com' ||
    useGoogleAuth ||
    gcsToken !== undefined ||
    gcsEndpoint !== undefined ||
    gcsUserProject !== undefined;
  const authorizationHeader = Object.entries(headers ?? {}).find(
    ([name]) => name.toLowerCase() === 'authorization',
  )?.[1] ?? '';
  const hasAuthorizationHeader = authorizationHeader.trim().length > 0;
  if (
    catalogUrl?.protocol === 'http:' &&
    !localHost(catalogUrl.hostname) &&
    (token || oauth2 || hasAuthorizationHeader || useGoogleAuth)
  ) {
    throw new Error(
      'Remote catalog authentication requires an HTTPS catalog URL.',
    );
  }
  const useAzure =
    useOneLakeCatalog ||
    optionalText(environment, 'ICEBERG_AZURE_TOKEN') !== undefined ||
    optionalText(environment, 'ICEBERG_AZURE_SAS_TOKEN') !== undefined;
  let storageProvider: Exclude<StorageProvider, 'auto'>;
  if (configuredProvider !== 'auto') {
    storageProvider = configuredProvider;
  } else if (useGcs && useAzure) {
    storageProvider = 'multi';
  } else if (useGcs) {
    storageProvider = 'gcs';
  } else if (useAzure) {
    storageProvider = 'azure';
  } else {
    storageProvider = 's3';
  }
  const useStorageProvider = (provider: Exclude<StorageProvider, 'auto' | 'multi'>) =>
    storageProvider === provider || storageProvider === 'multi';

  const configuredSecrets = [
    token,
    gcsToken,
    optionalText(environment, 'ICEBERG_AZURE_TOKEN'),
    optionalText(environment, 'ICEBERG_AZURE_SAS_TOKEN'),
    clientSecret,
    optionalText(environment, 'AWS_ACCESS_KEY_ID'),
    optionalText(environment, 'AWS_SECRET_ACCESS_KEY'),
    optionalText(environment, 'AWS_SESSION_TOKEN'),
    optionalText(environment, 'AZURE_CLIENT_SECRET'),
    optionalText(environment, 'AZURE_CLIENT_CERTIFICATE_PASSWORD'),
    optionalText(environment, 'AZURE_CLIENT_ASSERTION'),
    optionalText(environment, 'GOOGLE_OAUTH_ACCESS_TOKEN'),
    ...Object.values(headers ?? {}),
    ...Object.values(tokenHeaders ?? {}),
    ...(s3Endpoint ? Array.from(s3Endpoint.searchParams.values()) : []),
    ...(gcsEndpoint ? Array.from(gcsEndpoint.searchParams.values()) : []),
    ...(catalogUrl ? Array.from(catalogUrl.searchParams.values()) : []),
    ...Array.from((oauth2 ? new URL(oauth2.tokenUrl).searchParams : new URLSearchParams()).values()),
  ].filter((value): value is string => Boolean(value));

  const secretRegistry = createSecretRegistry(configuredSecrets);
  const googleToken = googleAccessToken(secretRegistry.remember);
  const azureToken = optionalText(environment, 'ICEBERG_AZURE_TOKEN') ??
    (useOneLakeCatalog ? token : undefined);
  const azureSasToken = optionalText(environment, 'ICEBERG_AZURE_SAS_TOKEN');
  const azureCredentials: NonNullable<RestAzureOptions['credentials']> =
    azureToken
      ? { token: azureToken }
      : azureSasToken
        ? { sasToken: azureSasToken }
        : azureAccessToken(secretRegistry.remember);
  const tokenSource = token ?? (!oauth2 && useGoogleAuth ? googleToken : undefined);

  return {
    catalogType,
    ...(catalogUrl && { catalogUrl: catalogUrl.href }),
    ...(awsRegion && { awsRegion }),
    ...(warehouse && { warehouse }),
    ...(tokenSource && { token: tokenSource }),
    ...(oauth2 && { oauth2 }),
    ...(headers && { headers }),
    ...(delegation !== undefined && { accessDelegation: delegation }),
    ...(useStorageProvider('s3') && {
      s3: {
        ...s3Options,
        ...(delegation === false && { credentials: awsCredentials(secretRegistry.remember) }),
      },
    }),
    ...(useStorageProvider('gcs') && { gcs: {
      ...(gcsEndpoint && { endpoint: gcsEndpoint.href }),
      ...(gcsToken && { token: gcsToken }),
      ...(!gcsToken && useGoogleAuth && { token: googleToken }),
      ...(gcsUserProject && { userProject: gcsUserProject }),
    } }),
    ...(useStorageProvider('azure') && { azure: { credentials: azureCredentials } }),
    allowLocalFileIO: booleanValue(environment, 'ICEBERG_ALLOW_LOCAL_FILE_IO'),
    ...readLimits(environment),
    secrets: secretRegistry.secrets,
  };
}

export function loadDatasetConfig(
  datasets: readonly Dataset[], environment: Environment = process.env,
): LakehouseMcpConfig {
  if (!datasets.length) {
    throw new Error('Configure at least one dataset.');
  }
  return { catalogType: 'datasets', datasets, allowLocalFileIO: false, ...readLimits(environment), secrets: [] };
}

export function readLimits(environment: Environment) {
  return {
    timeoutMs: integerValue(
      environment,
      'LAKEHOUSE_MCP_TIMEOUT_MS',
      30_000,
      100,
      300_000,
    ),
    maxResultRows: integerValue(
      environment,
      'LAKEHOUSE_MCP_MAX_RESULT_ROWS',
      500,
      1,
      5_000,
    ),
    maxScannedRows: integerValue(
      environment,
      'LAKEHOUSE_MCP_MAX_SCANNED_ROWS',
      100_000,
      1,
      5_000_000,
    ),
    maxJoinComparisons: integerValue(
      environment,
      'LAKEHOUSE_MCP_MAX_JOIN_COMPARISONS',
      1_000_000,
      1,
      10_000_000,
    ),
    maxWorkingMemoryBytes: integerValue(
      environment,
      'LAKEHOUSE_MCP_MAX_WORKING_MEMORY_BYTES',
      32 * 1024 * 1024,
      1024 * 1024,
      256 * 1024 * 1024,
    ),
    maxResponseBytes: integerValue(
      environment,
      'LAKEHOUSE_MCP_MAX_RESPONSE_BYTES',
      1_000_000,
      1_024,
      10_000_000,
    ),
    maxSqlLength: integerValue(
      environment,
      'LAKEHOUSE_MCP_MAX_SQL_LENGTH',
      16_384,
      1_000,
      32_768,
    ),
  };
}
