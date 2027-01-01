# Lakehouse MCP features

[Project overview](README.md) · [Quick start](README.md#quick-start) · [CLI](README.md#connect-your-catalog) · [Guide](GUIDE.md)

## Discover tables

- Connect an MCP client to an Iceberg REST catalog and page through namespaces and tables.
- Inspect schemas, partition specifications, properties, references and snapshots.

## Connect data sources

- [Register named Parquet and Arrow datasets](GUIDE.md#query-parquet-and-arrow-datasets) from local files, in-memory buffers or pinned SeaweedFS receipts.
- [Reopen the same object snapshots](GUIDE.md#reopen-object-snapshots) with OpenDAL or an embedded S3 store.
- Join datasets to each other or to a retained Iceberg snapshot.
- Return projected rows as JSON or an Arrow IPC stream for Polars and Daft.

## Read a specific version

- Select columns and bound the number of rows returned from a table.
- Choose a snapshot ID, branch or tag to inspect saved data.

## Explore queries

- Inspect logical inserts, deletes and paired update images between saved snapshots. Append-only ranges can read just the added files.
- [Inspect partitions and estimate scan costs](docs/tools.md#inspect-partitions-and-estimate-scan-cost) with file counts, byte totals, and data rows at a pinned snapshot.
- Join two pinned tables with read-only SQL and preview the operator tree.
- Configure cloud storage access separately from the MCP server entry point.

[Quick start](README.md#quick-start) · [Public imports](GUIDE.md#public-imports) · [Tool reference](docs/tools.md) · [Configuration](docs/configuration.md)
