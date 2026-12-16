# lakehouse-mcp

Connect MCP clients to Apache Iceberg REST catalogs, including Polaris,
Nessie, Gravitino, Lakekeeper, AWS Glue, BigLake, and OneLake. Discover
namespaces and tables, inspect schemas and snapshots, read a bounded set of
rows, and run read-only SQL over the selected table.

The server builds on `iceberg-typescript` for catalog access and `iceberg-sql`
for restricted SQL queries. It runs as a local stdio process on Node.js 22.15
or later.

## Tools

| Tool | What it returns |
| --- | --- |
| `list_namespaces` | A page of namespaces below a parent, or top-level namespaces. |
| `list_tables` | A page of table identifiers in one namespace. |
| `describe_table` | Schema, partition spec, properties, refs, and current snapshot. |
| `read_table` | Bounded rows with optional columns, snapshot ID, or branch or tag. |
| `query_table` | Bounded read-only SQL results from one selected table or snapshot. |
| `read_metadata_table` | Iceberg metadata such as snapshots, refs, files, manifests, and partitions. |

Every exposed tool is read-only. SQL runs in a restricted session that can see
only the table selected for that call. The server applies result row, scanned
row, memory, response size, SQL length, and time limits.

Listing and metadata tools return `nextOffset` when another page is available.
Pass it as `offset` on the next call. Pages follow the catalog or table's
ordering and reflect changes made between calls. The maximum supported offset
is 1,000,000. Later pages scan past earlier entries.

Row and SQL results include `truncated` when more rows matched than the
requested limit. Use SQL `ORDER BY` when row order matters. Iceberg table scans
can return rows in any order.

## Read a saved version

Pass a `snapshotId` as a decimal string or a branch or tag as `ref` to
`read_table` or `query_table`. Find IDs and refs with `read_metadata_table`.
For example, these arguments read a tag named `release_1`:

```json
{
  "namespace": ["analytics"],
  "table": "orders",
  "ref": "release_1",
  "columns": ["order_id", "region"],
  "limit": 50
}
```

The metadata tool also supports `metadata_log_entries`, `entries`,
`all_entries`, `files`, `data_files`, `delete_files`, `all_files`,
`all_data_files`, `all_delete_files`, `manifests`, `all_manifests`,
`partitions`, and `position_deletes`. File and manifest metadata may require
access to table storage.

## Read data produced by Flink and Tableflow

Flink's Iceberg sinks and Tableflow's Iceberg output publish table snapshots.
Point this server at the same REST catalog and namespace to inspect committed
data. A new call loads the table's current metadata. Use `snapshotId` or `ref`
to revisit a saved version. Tableflow's Delta output can be read with Delta
Lake tooling.

## Configure the catalog

Build the project with `npm ci` and `npm run build`. Set the catalog URL and
credentials in the environment used to start the server. For a bearer token:

```sh
export ICEBERG_CATALOG_URL=https://catalog.example.com
export ICEBERG_WAREHOUSE=analytics
export ICEBERG_TOKEN='your-short-lived-read-token'
npm start
```

For AWS Glue, set `ICEBERG_CATALOG_TYPE=aws-glue` and configure
`ICEBERG_AWS_REGION` and `ICEBERG_WAREHOUSE` with the AWS region and Glue
catalog ID. The server signs catalog requests with the standard AWS credential
chain. `ICEBERG_CATALOG_URL` can point to a custom Glue REST endpoint; the
regional endpoint is selected automatically when it is omitted.

```sh
export ICEBERG_CATALOG_TYPE=aws-glue
export ICEBERG_AWS_REGION=us-east-1
export ICEBERG_WAREHOUSE=123456789012
export AWS_PROFILE=analytics-reader
npm start
```

The server also accepts OAuth2 client credentials:

```sh
export ICEBERG_CATALOG_URL=https://catalog.example.com
export ICEBERG_WAREHOUSE=analytics
export ICEBERG_OAUTH_TOKEN_URL=https://identity.example.com/oauth/token
export ICEBERG_CLIENT_ID=lakehouse-reader
export ICEBERG_CLIENT_SECRET='your-client-secret'
export ICEBERG_OAUTH_SCOPE='catalog.read'
npm start
```

For a provider that expects client credentials in the request body, set
`ICEBERG_OAUTH_CLIENT_AUTH=client_secret_post`. Optional
`ICEBERG_OAUTH_AUDIENCE` and `ICEBERG_OAUTH_RESOURCE` values are passed to the
token endpoint.

Set `ICEBERG_CATALOG_HEADERS` or `ICEBERG_OAUTH_TOKEN_HEADERS` to a JSON object
when a catalog or identity provider expects additional headers. Polaris users
can set a realm header like this:

```sh
export ICEBERG_CATALOG_HEADERS='{"Polaris-Realm":"analytics"}'
```

S3, Google Cloud Storage, and Azure storage are supported.
`ICEBERG_STORAGE_PROVIDER=auto` selects Google Cloud Storage for BigLake or
Google storage settings, Azure for OneLake or Azure credentials, and S3 for
other catalog URLs. Set it to `s3`, `gcs`, or `azure` for a custom catalog, or
to `multi` when one catalog uses several storage providers. Catalog-vended
credentials are requested automatically. For direct
S3 access, the AWS SDK uses its standard credential chain, including
environment credentials, profiles, workload roles, and instance roles.

For BigLake, the server uses Google Application Default Credentials for the
catalog and storage by default. Set `ICEBERG_TOKEN` to provide a catalog
access token; storage continues to use ADC. Set `ICEBERG_GCS_TOKEN` when the
storage service uses a separate access token, and set
`ICEBERG_GCS_USER_PROJECT` for request billing. Set
`ICEBERG_GCP_USE_ADC=true` to use ADC with another REST catalog.

For Azure storage, the server uses the Azure identity credential chain by
default. Set `ICEBERG_AZURE_TOKEN` or `ICEBERG_AZURE_SAS_TOKEN` when your
deployment supplies a storage credential directly. `ICEBERG_TOKEN` can hold a
Microsoft Entra storage token for OneLake.

Set `ICEBERG_ACCESS_DELEGATION=none` to omit the delegation header and use
application credentials. Set it to `vended-credentials` or `remote-signing`
to select a mode explicitly; `auto` lets the Iceberg client choose the
delegation modes supported by the selected provider. `ICEBERG_S3_ENDPOINT` and
`ICEBERG_S3_PATH_STYLE` configure S3-compatible storage. `ICEBERG_GCS_ENDPOINT`
configures a Google-compatible endpoint. Local filesystem access is available
with `ICEBERG_ALLOW_LOCAL_FILE_IO=true` for a trusted catalog.

Remote catalog authentication uses HTTPS. Set
`ICEBERG_ALLOW_INSECURE_HTTP=true` for trusted custom HTTP catalog or storage
endpoints when the selected authentication mode supports them.

## Connect an MCP client

Add a stdio server entry to the client's MCP configuration. `npx` downloads and
starts the package, and the process inherits the listed environment variables:

```json
{
  "mcpServers": {
    "lakehouse": {
      "command": "npx",
      "args": ["--yes", "lakehouse-mcp"],
      "env": {
        "ICEBERG_CATALOG_URL": "https://catalog.example.com",
        "ICEBERG_WAREHOUSE": "analytics",
        "ICEBERG_TOKEN": "your-short-lived-read-token"
      }
    }
  }
}
```

The stdio protocol uses standard output. Diagnostics are written to standard
error.

## Query a table

`query_table` takes a namespace, table name, SQL statement, and optional row
limit. Refer to the selected table as `lakehouse_table`:

```sql
SELECT region, count(*) AS orders
FROM lakehouse_table
GROUP BY region
ORDER BY orders DESC
```

The restricted SQL engine permits read queries against the registered table.
SQL values are returned as JSON. 64-bit integers and decimals are strings,
dates and timestamps use ISO formats, and binary values use an object with
`encoding: "base64"` and a `data` field. Lists and structs become JSON arrays
and objects. Maps use an `entries` array of key-value pairs.

`columns` contains the output name, type, and row-object `key` for each result
column. A key matches its output name when unique. Duplicate names receive
unique keys while `name` retains the original label.

## Configuration

| Variable | Default | Purpose |
| --- | --- | --- |
| `ICEBERG_CATALOG_URL` | REST catalogs | REST catalog URL; AWS Glue selects its regional endpoint. |
| `ICEBERG_CATALOG_TYPE` | `rest` | `rest` or `aws-glue`. |
| `ICEBERG_WAREHOUSE` | Catalog default | Warehouse or required AWS Glue catalog ID. |
| `ICEBERG_AWS_REGION` | `AWS_REGION` or `AWS_DEFAULT_REGION` | AWS Glue and S3 region. |
| `ICEBERG_TOKEN` | — | REST bearer token. |
| `ICEBERG_OAUTH_TOKEN_URL` | — | OAuth2 token endpoint. |
| `ICEBERG_CLIENT_ID` | — | OAuth2 client ID. |
| `ICEBERG_CLIENT_SECRET` | — | OAuth2 client secret. |
| `ICEBERG_OAUTH_SCOPE` | — | OAuth2 scope. |
| `ICEBERG_OAUTH_CLIENT_AUTH` | Provider default | `client_secret_basic` or `client_secret_post`. |
| `ICEBERG_OAUTH_AUDIENCE` | — | OAuth2 audience. |
| `ICEBERG_OAUTH_RESOURCE` | — | OAuth2 resource. |
| `ICEBERG_CATALOG_HEADERS` | — | JSON object of catalog request headers. |
| `ICEBERG_OAUTH_TOKEN_HEADERS` | — | JSON object of token request headers. |
| `ICEBERG_GCP_USE_ADC` | BigLake auto-detect | Use Google Application Default Credentials for the catalog. |
| `ICEBERG_STORAGE_PROVIDER` | `auto` | `auto`, `s3`, `gcs`, `azure`, or `multi`. |
| `ICEBERG_ACCESS_DELEGATION` | `auto` | `auto`, `none`, `vended-credentials`, or `remote-signing`. |
| `ICEBERG_S3_REGION` | AWS default | S3 region. |
| `ICEBERG_S3_ENDPOINT` | — | S3-compatible endpoint. |
| `ICEBERG_S3_PATH_STYLE` | SDK default | Use path-style S3 requests. |
| `ICEBERG_GCS_TOKEN` | Google ADC | Google Cloud Storage access token override. |
| `ICEBERG_GCS_ENDPOINT` | Google default | Google-compatible storage endpoint. |
| `ICEBERG_GCS_USER_PROJECT` | — | Google Cloud project used for request billing. |
| `ICEBERG_AZURE_TOKEN` | Azure identity chain | Azure Storage access token. |
| `ICEBERG_AZURE_SAS_TOKEN` | Azure identity chain | Azure Storage SAS token. |
| `ICEBERG_ALLOW_LOCAL_FILE_IO` | `false` | Enable filesystem access supplied by a trusted catalog. |
| `ICEBERG_ALLOW_INSECURE_HTTP` | `false` | Allow HTTP for trusted custom catalog and storage endpoints where the selected authentication mode supports it. |
| `LAKEHOUSE_MCP_TIMEOUT_MS` | `30000` | Catalog and query operation timeout. |
| `LAKEHOUSE_MCP_MAX_RESULT_ROWS` | `500` | Maximum rows returned by row and SQL tools. |
| `LAKEHOUSE_MCP_MAX_SCANNED_ROWS` | `100000` | Maximum rows delivered to a SQL statement. |
| `LAKEHOUSE_MCP_MAX_WORKING_MEMORY_BYTES` | `33554432` | SQL working memory budget. |
| `LAKEHOUSE_MCP_MAX_RESPONSE_BYTES` | `1000000` | Maximum serialized tool response size. |
| `LAKEHOUSE_MCP_MAX_SQL_LENGTH` | `16384` | Maximum SQL statement length. |

Explicit credential values and Google or Azure access tokens acquired by the
server are redacted from tool error messages. Credential-like table properties
and snapshot summary fields are returned as `[redacted]`. Choose a catalog
identity with read-only permissions to match the tools.

## Development

```sh
npm ci
npm run build
npm run typecheck
npm run lint
npm test
```

## License

Apache License 2.0. See [LICENSE](LICENSE).
