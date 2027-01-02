# Lakehouse MCP - Query Iceberg, Parquet and Arrow with read-only SQL

Use a Model Context Protocol (MCP) client to join Parquet files and Arrow datasets with an Apache Iceberg snapshot. Get the results as JSON rows or an Arrow stream.

Node.js 22.15+ · [`lakehouse-mcp` on npm](https://www.npmjs.com/package/lakehouse-mcp) · [Quick start](#quick-start) · [Install from source](#install-from-source) · [CLI](#connect-your-catalog) · [Features](https://github.com/Lakehouse-Typescript/lakehouse-mcp/blob/main/FEATURES.md) · [Guide](https://github.com/Lakehouse-Typescript/lakehouse-mcp/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

## Quick start

### Try the offline demo

Explore the sample orders by listing the tables in `analytics` and querying a temporary Iceberg catalog. Configure your
MCP client to launch `npx lakehouse-mcp --demo`. If your client uses JSON,
add this entry and connect.

```json
{
  "mcpServers": {
    "lakehouse-demo": { "command": "npx", "args": ["--yes", "lakehouse-mcp", "--demo"] }
  }
}
```

List the tables in `analytics`, then call `query_table` to rank stores by sales.

```json
{
  "namespace": ["analytics"],
  "table": "orders",
  "sql": "SELECT store_id, SUM(cents) AS sales FROM lakehouse_table GROUP BY store_id ORDER BY sales DESC"
}
```

Store `2` leads with 3,300 cents, followed by store `1` with 2,500. The
`analytics.stores` table identifies them as Oslo and Berlin. Compare the two
`orders` snapshots to find the 1,500-cent sale that put Oslo ahead. The demo
removes its temporary files on exit.

### Join Parquet refunds to Iceberg orders

The demo also includes Parquet `refunds` and Arrow `shipments`. Call
`query_dataset` with these arguments to compare refunds to purchases.

```json
{
  "dataset": "refunds",
  "secondTable": { "namespace": ["analytics"], "table": "orders" },
  "sql": "SELECT a.order_id, b.cents, a.refund_cents FROM lakehouse_table a JOIN lakehouse_second b ON a.order_id = b.id ORDER BY a.order_id"
}
```

Order 1 received 500 cents back on a 2,500-cent purchase. Order 3 received
200 cents back on 1,500. [Register your own files or approved SeaweedFS exports](GUIDE.md#query-parquet-and-arrow-datasets)
with `--datasets datasets.json`. The dataset tools also run on their own.

### Connect your catalog

Install the server locally and check its version and options.

```sh
npm install lakehouse-mcp
npx lakehouse-mcp --version
npx lakehouse-mcp --help
```

Add this entry to your MCP client with your catalog URL, warehouse and a short-lived, read-only token. Keep the token in your client’s secret store when available.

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

Call `list_namespaces` with `{"limit":20}`. Pick a namespace from the result and pass it to `list_tables`. For `analytics`, use `{"namespace":["analytics"],"limit":20}`.

The [client walkthrough](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs/blob/main/docs/guides/explore-iceberg-with-mcp.md) takes you from listing tables to running a read-only query.

## Install from source

### Run the local CLI

After `npm install` and `npm run build` in the repository root, use these commands to see the options and version for `lakehouse-mcp`.

```sh
npm run --silent cli -- --help
npm run --silent cli -- --version
```

### Test the npm archive

Pack the checkout and install the archive in a temporary project. The final command prints the version of `lakehouse-mcp` from that project.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz
"$app/node_modules/.bin/lakehouse-mcp" --version
```

## Guides

[Inspect tables and run SQL](https://github.com/Lakehouse-Typescript/lakehouse-mcp/blob/main/docs/tools.md) · [Configure a catalog](https://github.com/Lakehouse-Typescript/lakehouse-mcp/blob/main/docs/configuration.md) · [Cloud providers](https://github.com/Lakehouse-Typescript/lakehouse-mcp/blob/main/GUIDE.md#optional-provider-packages) · [Embed the server](https://github.com/Lakehouse-Typescript/lakehouse-mcp/blob/main/GUIDE.md#embed-the-server) · [Development](https://github.com/Lakehouse-Typescript/lakehouse-mcp/blob/main/GUIDE.md#development)
