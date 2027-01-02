import type { RestAzureOptions } from 'iceberg-typescript/rest';

export function awsCredentials(remember: (secret: string) => void) {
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

export function googleAccessToken(rememberSecret: (secret: string) => void): () => Promise<string> {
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

export function azureAccessToken(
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
