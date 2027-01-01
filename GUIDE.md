# Lakehouse MCP tools, providers and server APIs

[Project overview](README.md) · [Quick start](README.md#quick-start) · [CLI](README.md#connect-your-catalog) · [Features](FEATURES.md)

- [Find a table](#find-a-table)
- [Query Parquet and Arrow datasets](#query-parquet-and-arrow-datasets)
- [Check the local installation](#check-the-local-installation)
- [Embed the server](#embed-the-server)
- [Guides](#guides)
- [Optional provider packages](#optional-provider-packages)
- [Public imports](#public-imports)
- [Narrow caught errors](#narrow-caught-errors)
- [Development](#development)

## Find a table

Call `list_namespaces` with `{"limit":20}`. If the response includes the
`analytics` namespace, call `list_tables` with
`{"namespace":["analytics"],"limit":20}`. Pass the returned `nextOffset`
as `offset` to fetch the next page. Start with a small page to keep the
response short while you explore a large catalog.

Once you find a table, call `describe_table` with its namespace and name.
For example, use `{"namespace":["analytics"],"table":"events"}` to inspect
the schema and current snapshot. To count rows, pass the same two fields
and `"sql":"SELECT COUNT(*) FROM lakehouse_table"` to `query_table`.
The server can use snapshot totals when the metadata establishes an exact
count. Filtered queries read the selected data.

Keep the `identifier` and `snapshotId` from the structured content of
`read_table`, `query_table` or `explain_query` with your results. Each call
returns the selected snapshot as an exact decimal string. An empty table
starts with `snapshotId: null`. To repeat a preview of the same data, pass
the returned ID as `snapshotId` on your next call.

## Query Parquet and Arrow datasets

Launch `lakehouse-mcp --demo` to try the full workflow offline. Call
`list_datasets` to find Parquet `refunds` and Arrow `shipments`. These
arguments for `query_dataset` join the two using their exact order IDs.

```json
{
  "dataset": "refunds",
  "secondDataset": { "dataset": "shipments" },
  "sql": "SELECT a.order_id, b.carrier, a.refund_cents FROM lakehouse_table a JOIN lakehouse_second b ON a.order_id = b.order_id ORDER BY a.order_id"
}
```

Order 1 went by bike and received a 500-cent refund. Order 3 went by rail
and received 200 cents. To compare refunds with the original purchases,
choose an Iceberg table as the second input.

```json
{
  "dataset": "refunds",
  "secondTable": { "namespace": ["analytics"], "table": "orders" },
  "sql": "SELECT a.order_id, b.cents, a.refund_cents FROM lakehouse_table a JOIN lakehouse_second b ON a.order_id = b.id ORDER BY a.order_id"
}
```

The response includes the dataset `version` and `secondTable.snapshotId`.
Pass those values back on the corresponding inputs to repeat the query.
The second input accepts either a dataset and optional version or an
Iceberg table and optional `snapshotId` or `ref`.

### Register files

Save a manifest like this as `datasets.json` beside the data.

```json
{
  "datasets": [
    { "name": "sales", "format": "parquet", "files": ["part-0.parquet", "part-1.parquet"] },
    { "name": "stores", "format": "arrow", "files": ["stores.arrow"], "description": "Store directory" }
  ]
}
```

Run `lakehouse-mcp --datasets datasets.json` for the four dataset tools.
Set the REST or Glue catalog environment variables to add the Iceberg tools,
or use `--demo --datasets datasets.json` to join your files to sample tables.
The server resolves file names relative to the manifest. Clients select
datasets by name. File locations and storage endpoints stay on the server.

1. Call `list_datasets` with `{}` to see names, formats and descriptions.
2. Call `describe_dataset` with `{"dataset":"sales"}` to get the schema,
   version, file count, byte size and exact row count.
3. Call `read_dataset` with `{"dataset":"sales","columns":["order_id"],"limit":20}`.
   Copy `version` and pass `nextOffset` as `offset` for each following page.
   A changed version prompts a fresh read. A final page has `nextOffset: null`.
4. Call `query_dataset` with `{"dataset":"sales","sql":"SELECT COUNT(*) AS n FROM lakehouse_table"}`.
   A whole-dataset count uses the verified file counts. Filtered queries scan data.

Each dataset contains 1 to 256 ordered files with compatible flat scalar
schemas. Choose names starting with a letter or underscore, followed by
letters, digits, underscores or hyphens, up to 128 ASCII characters.
Arrow IPC files support remote previews and column projection. With an Arrow
reader that exports `openIPCRangeStream`, stored IPC streams use message headers
to count rows and fetch only the selected column buffers during a scan. Earlier
readers use sequential chunks for streams. Parquet uses the installed
`parquet-typescript` reader. Prefer standard
logical timestamps, local times up to microsecond precision and decimals up
to 38 digits. SQL expands negative Arrow decimal scales to whole numbers
and widens precision for fractional scales, within the same 38-digit limit.
The server reports incompatible schemas before returning rows.

### Read approved SeaweedFS exports

Save the JSON array returned by `runtime.artifacts(sessionId)` from
[Omnigent](https://github.com/Lakehouse-Typescript/omnigent-typescript)
or an array of [SeaweedFS](https://github.com/Lakehouse-Typescript/seaweedfs-typescript)
`filer.reference(path)` results as `sales-receipts.json`. Use one format and
the intended file order. Add this entry to your manifest's `datasets` array.

```json
{
  "name": "approved_sales",
  "format": "parquet",
  "filerUrl": "https://filer.example.com",
  "receipts": "sales-receipts.json"
}
```

Each reference has a canonical `seaweedfs:///` URI, a byte `size` and a quoted
strong `eTag`. The server checks each range against the ETag, size and exact
byte interval. It also verifies the optional `rows` and `format` fields.
The optional SHA-256 value contributes to the version identity. Full-file
hash verification belongs in the publication step so reads can stay ranged.
Use HTTPS or loopback HTTP. Restart with the next approved receipt set to
refresh the dataset. Manifest and receipt files each support up to 4 MiB.

### Return an Arrow stream

Add `"output":"arrow"` to `read_dataset`, `query_dataset`, `read_table` or
`query_table`. The default is JSON. For Arrow, the MCP client receives
a base64 IPC stream at `structuredContent.arrow.data`. Read it with
[Polars](https://github.com/Lakehouse-Typescript/polars-typescript) or
[Daft](https://github.com/Lakehouse-Typescript/daft-typescript).

```js
import { readIpc } from "polars-typescript";
import { readArrow } from "daft-typescript";

const result = await client.callTool({
  name: "read_dataset",
  arguments: { dataset: "refunds", output: "arrow" }
});
if (result.isError) throw new Error(result.content[0].text);
const bytes = Buffer.from(result.structuredContent.arrow.data, "base64");
const frame = readIpc(bytes);
const rows = await readArrow(bytes).collect();
```

Arrow preserves exact signed 64-bit IDs, nulls and scalar column types,
including the schema of an empty result. JSON represents large integers
and exact decimals as strings. Both formats share the configured SQL,
row, memory, deadline and response limits. For larger results, select
a smaller page or project fewer columns.

## Check the local installation

For a local installation, run

```sh
npm install lakehouse-mcp
npx lakehouse-mcp --version
npx lakehouse-mcp --help
```

Both checks work before you configure a catalog. The core install supports REST
catalogs. Add [provider packages](#optional-provider-packages) as needed.

If npm reports a disk quota error (`EDQUOT` or Linux error `-122`), check the
volume holding your project and the cache shown by `npm config get cache`.
For projects under `/tmp`, try a project directory under your home folder
with enough available space.

See [catalog configuration](docs/configuration.md) for other authentication
and storage options, and [table discovery](docs/tools.md#discover-a-table)
for the first tool calls.

## Embed the server

```ts
import { createServer, loadConfig } from "lakehouse-mcp";

const server = createServer(loadConfig({
  ICEBERG_CATALOG_URL: "https://catalog.example.com",
}));
```

Connect the returned server to your MCP transport. Configuration can also be
loaded from the process environment with `loadConfig()`.

To set budgets in code, pass numeric overrides to either
`loadConfig(environment, overrides)` or `loadDatasetConfig(datasets, environment, overrides)`.
Each explicit value takes precedence over the environment. The remaining fields
use `DEFAULT_MCP_LIMITS`. Preview the same frozen settings with `resolveMcpLimits`.

```ts
import { createServer, loadConfig, resolveMcpLimits, type LakehouseMcpLimits } from "lakehouse-mcp";

const env = { ICEBERG_CATALOG_URL: "https://catalog.example.com", LAKEHOUSE_MCP_TIMEOUT_MS: "5000" };
const overrides = { maxResultRows: 25 } satisfies Partial<LakehouseMcpLimits>;
const limits = resolveMcpLimits(overrides, env);
console.log(limits.maxResultRows, limits.timeoutMs); // 25 5000
const config = loadConfig(env, overrides);
await using server = createServer(config);
console.log(server.limits.maxResultRows); // 25
```

`server.limits` is a frozen snapshot of the seven numeric budgets. You can log
it separately from connection settings. The read and query tools advertise
their default row count and server cap through `listTools()`.

A query with 25 matches returns 25 rows and `truncated: false`. With more matches,
the server reads one extra row to set `truncated: true` and still returns 25 rows.

In TypeScript, use `await using server = createServer(config)` inside the
scope that owns the transport. Scope exit waits for `server.close()` even
when the caller throws.

For a dataset-only server, pass immutable buffers or pinned file references.
This example uses a Polars data frame and receipts from an Omnigent runtime.

```ts
import { bufferDataset, createServer, loadDatasetConfig, seaweedDataset } from "lakehouse-mcp";

const datasets = [
  bufferDataset("stores", "arrow", frame.writeIpc()),
  seaweedDataset("sales", "parquet", filerUrl, runtime.artifacts(sessionId)),
];
const server = createServer(loadDatasetConfig(datasets));
```

### Reopen object snapshots

Save the receipts from an [OpenDAL](https://github.com/Lakehouse-Typescript/opendal-typescript)
operator or an [S3 storage reader](https://github.com/Lakehouse-Typescript/s3-typescript)
in publication order. After a restart, the same receipts work with either reader
configured for that bucket and root. This example uses an OpenDAL operator.

```ts
import { createServer, loadDatasetConfig, snapshotDataset } from "lakehouse-mcp";

const path = "daily/sales.parquet";
const saved = JSON.stringify([operator.snapshot(path, await operator.stat(path))]);
const sales = snapshotDataset("sales", "parquet", operator, JSON.parse(saved));
const server = createServer(loadDatasetConfig([sales]));
```

The application selects the reader and keeps it open across calls. MCP closes
each snapshot handle after the request. For an embedded store, use
`createSnapshotReader(store, { bucket, root })` from `s3-typescript/storage`.
The ordered receipts determine the dataset version used for pagination.

To combine files with a configured catalog, use
`createServer({ ...loadConfig(), datasets: await loadDatasets("datasets.json") })`.
Import all three functions from `lakehouse-mcp`. Custom adapters can implement
`Dataset.open(context)` to supply an ordered set of range readers, an opaque
version and an optional `close()`. The server closes the view after each call,
including query errors and cancellation.

## Guides

[Guide index](docs/index.md)

- [Catalog configuration](docs/configuration.md)
- [Tools and queries](docs/tools.md)

## Optional provider packages

Install the packages for your catalog and storage provider alongside `lakehouse-mcp`.

```sh
# S3
npm install @aws-sdk/client-s3 @smithy/protocol-http
# AWS Glue catalog authentication
npm install @aws-sdk/credential-provider-node @smithy/hash-node @smithy/signature-v4 @smithy/protocol-http
# Google Cloud application default credentials
npm install google-auth-library
# Azure application default credentials
npm install @azure/identity
```

## Public imports

| Import | Use |
| --- | --- |
| `lakehouse-mcp` | Create a server, load a manifest, or register buffer and SeaweedFS datasets |
| `lakehouse-mcp/config` | Load a catalog or dataset configuration, or inspect `DEFAULT_MCP_LIMITS` and `resolveMcpLimits` |
| `lakehouse-mcp/server` | `createServer` for an embedded transport |
| `lakehouse-mcp/errors` | Public error definitions |
| `lakehouse-mcp/package.json` | Installed package metadata |

## Narrow caught errors

Import `isResponseSizeError` from `lakehouse-mcp/errors`.
`isResponseSizeError(error)` narrows a caught value to `ResponseSizeError`.
This identifies responses that exceed the configured byte budget.

## Development

```sh
npm ci
npm run build
npm run typecheck
npm run lint
npm test
```

The manually triggered SQL budget workflow builds `iceberg-sql` from `main` and
verifies bounded joins through the MCP protocol. Set the `ICEBERG_SQL_REF`
repository variable to verify another branch and enable the job on pushes and
pull requests. With that SQL build installed locally, run
`LAKEHOUSE_MCP_REQUIRE_JOIN_LIMIT=1 npm test` to require join budget support.

Run `npm run test:readme-installs` to check the documented installations against
published packages in clean temporary projects. The core install check starts
the packed server and queries a REST catalog with cloud SDKs omitted.

### Choose a count plan

An unfiltered whole-table count can use the snapshot total when the delete
counts are known to be zero. The planner fixtures compare that case with
filtered queries and snapshots that record only some delete statistics.

```sh
npm run build
node --test tests/metadata-count.test.mjs
```
