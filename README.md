# Lakehouse MCP — Explore Apache Iceberg with SQL

Connect MCP clients to Apache Iceberg REST catalogs to discover tables, inspect snapshots, and run read-only SQL. The TypeScript server uses `iceberg-typescript` for catalog access and `iceberg-sql` to query rows.

Node.js 22.15.0+ · [`lakehouse-mcp` on npm][lh-pkg] · [Ecosystem][lh-hub]

[Quick start](#quick-start) · [Provider packages](#optional-provider-packages) · [Features](https://github.com/Lakehouse-Typescript/lakehouse-mcp/blob/main/FEATURES.md) · [Guides](#guides) · [Development](#development) · [License](#license)

## Quick start

With Node.js 22.15 or later, you can [check the installation](#check-the-local-installation)
before connecting to a catalog. Add this stdio server to your MCP client's
configuration, replacing the catalog URL, warehouse, and token with your
read-only catalog settings.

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

Use your client's secret store for the token when available.

### Find a table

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

### Check the local installation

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

### Embed the server

```ts
import { createServer, loadConfig } from "lakehouse-mcp";

const server = createServer(loadConfig({
  ICEBERG_CATALOG_URL: "https://catalog.example.com",
}));
```

Connect the returned server to your MCP transport. Configuration can also be
loaded from the process environment with `loadConfig()`.

In TypeScript, use `await using server = createServer(config)` inside the
scope that owns the transport. Scope exit waits for `server.close()` even
when the caller throws.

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
| `lakehouse-mcp` | Create a server from configuration |
| `lakehouse-mcp/config` | `loadConfig` and `LakehouseMcpConfig` |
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

## License

Apache License 2.0. See [LICENSE](LICENSE).

[lh-pkg]: https://www.npmjs.com/package/lakehouse-mcp
[lh-hub]: https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs
