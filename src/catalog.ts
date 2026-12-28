import { RestCatalog } from 'iceberg-typescript/rest';
import type { RestCatalogConnectOptions } from 'iceberg-typescript/rest';
import { connectGlueCatalog } from 'iceberg-typescript/glue';
import type { GlueCatalogOptions } from 'iceberg-typescript/glue';
import type { LakehouseMcpConfig } from './config.js';

function awaitWithSignal<T>(
  promise: Promise<T>,
  signal: AbortSignal | undefined,
): Promise<T> {
  if (!signal) {
    return promise;
  }
  signal.throwIfAborted();
  return new Promise((resolve, reject) => {
    const cleanup = () => signal.removeEventListener('abort', onAbort);
    const onAbort = () => {
      cleanup();
      reject(signal.reason);
    };
    signal.addEventListener('abort', onAbort, { once: true });
    if (signal.aborted) {
      onAbort();
    }
    promise.then(
      (value) => {
        cleanup();
        resolve(value);
      },
      (error: unknown) => {
        cleanup();
        reject(error);
      },
    );
  });
}

export class CatalogConnection {
  readonly #config: LakehouseMcpConfig;
  #catalog: RestCatalog | undefined;
  #connection: Promise<RestCatalog> | undefined;

  constructor(config: LakehouseMcpConfig) {
    this.#config = config;
  }

  async get(signal?: AbortSignal): Promise<RestCatalog> {
    signal?.throwIfAborted();
    if (this.#catalog) {
      return this.#catalog;
    }
    let pending = this.#connection;
    if (!pending) {
      pending = this.#connectCatalog();
      this.#connection = pending;
      void pending.then(
        (catalog) => {
          if (this.#connection === pending) {
            this.#catalog = catalog;
          }
        },
        () => {
          if (this.#connection === pending) {
            this.#connection = undefined;
          }
        },
      );
    }
    return awaitWithSignal(pending, signal);
  }

  #connectCatalog(): Promise<RestCatalog> {
    if (this.#config.catalogType === 'aws-glue') {
      const { awsRegion, warehouse, catalogUrl, headers, s3, gcs, azure, accessDelegation } =
        this.#config;
      const options: GlueCatalogOptions = {
        region: awsRegion!,
        warehouse: warehouse!,
        ...(catalogUrl && { endpoint: catalogUrl }),
        ...(headers && { headers }),
        ...(gcs && { gcs }),
        ...(azure && { azure }),
        ...(accessDelegation !== undefined && { accessDelegation }),
        allowLocalFileIO: this.#config.allowLocalFileIO,
        timeoutMs: this.#config.timeoutMs,
        ...(s3 && { s3 }),
      };
      return connectGlueCatalog(options);
    }
    return RestCatalog.connect(
      this.#config.catalogUrl!,
      this.#connectOptions(),
    );
  }

  #connectOptions(): RestCatalogConnectOptions {
    const {
      token,
      oauth2,
      headers,
      s3,
      gcs,
      azure,
      warehouse,
      accessDelegation,
    } = this.#config;
    const common = {
      ...(this.#config.catalogFetch && { fetch: this.#config.catalogFetch }),
      ...(warehouse && { warehouse }),
      ...(headers && { headers }),
      ...(s3 && { s3 }),
      ...(gcs && { gcs }),
      ...(azure && { azure }),
      ...(accessDelegation !== undefined && { accessDelegation }),
      allowLocalFileIO: this.#config.allowLocalFileIO,
      timeoutMs: this.#config.timeoutMs,
    };
    return oauth2
      ? { ...common, oauth2 }
      : { ...common, ...(token !== undefined && { token }) };
  }
}
