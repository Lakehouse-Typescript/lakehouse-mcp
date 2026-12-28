# Lakehouse MCP — Apache Iceberg discovery and read-only SQL

Connect a Model Context Protocol (MCP) client to an Apache Iceberg REST catalog. Discover namespaces and tables, inspect snapshots and run read-only SQL against your data.

Node.js 22.15+ · [`lakehouse-mcp` on npm](https://www.npmjs.com/package/lakehouse-mcp) · [Features](https://github.com/Lakehouse-Typescript/lakehouse-mcp/blob/main/FEATURES.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

## Quick start

Install the server and check its version and options before connecting to a catalog.

```sh
npm install lakehouse-mcp
npx lakehouse-mcp --version
npx lakehouse-mcp --help
```

Add the following entry to your MCP client. Supply your catalog URL, warehouse and a short-lived read-only token. Use the client’s secret store for the token when available.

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

Call `list_namespaces` with `{"limit":20}`. Choose a namespace from the result and pass it to `list_tables`. For example, use `{"namespace":["analytics"],"limit":20}` for the `analytics` namespace.

## Guides

[Inspect tables and run SQL](docs/tools.md) · [Configure a catalog](docs/configuration.md) · [Cloud providers](https://github.com/Lakehouse-Typescript/lakehouse-mcp/blob/main/GUIDE.md#optional-provider-packages) · [Embed the server](https://github.com/Lakehouse-Typescript/lakehouse-mcp/blob/main/GUIDE.md#embed-the-server) · [Development](https://github.com/Lakehouse-Typescript/lakehouse-mcp/blob/main/GUIDE.md#development)
