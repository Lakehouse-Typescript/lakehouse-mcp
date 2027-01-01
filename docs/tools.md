# Tools and queries

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#connect-your-catalog) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

On this page

- [Discover a table](#discover-a-table)
- [Read a saved version](#read-a-saved-version)
- [Read data produced by Flink and Tableflow](#read-data-produced-by-flink-and-tableflow)
- [Inspect changed rows](#inspect-changed-rows)
- [Inspect partitions and estimate scan cost](#inspect-partitions-and-estimate-scan-cost)
- [Query a table](#query-a-table)
- [Join two snapshots](#join-two-snapshots)

| Tool | What it returns |
| --- | --- |
| `list_datasets` | A page of configured Parquet and Arrow names, formats and descriptions. |
| `describe_dataset` | Version, column types, file count, byte size and row count. |
| `read_dataset` | A projected page with a version and continuation offset. |
| `query_dataset` | Read-only SQL over a named dataset and an optional second dataset or Iceberg snapshot. |
| `list_namespaces` | A page of namespaces below a parent, or top-level namespaces. |
| `list_tables` | A page of table identifiers in one namespace. |
| `describe_table` | Schema, partition spec, properties, refs, and current snapshot. |
| `read_table` | Bounded rows with optional columns, snapshot ID, or branch or tag. |
| `inspect_partitions` | Partition values, file counts, delete counts and average file sizes for a pinned snapshot. |
| `explain_query` | Estimated scan cost and operator tree for a query, including optional `secondTable`, `snapshotId` or `ref` selections. |
| `compare_snapshots` | Schema IDs and changes in recorded row, file and byte totals. Pass `from` and `to` as snapshot ID strings. Missing totals yield `null`. Row totals describe data files before delete application. |
| `read_snapshot_changes` | A page of logical row changes between two retained snapshots. |
| `query_table` | Bounded read-only SQL results from one or two selected tables. |
| `read_metadata_table` | Iceberg metadata such as snapshots, refs, files, manifests, and partitions. |

[Dataset tools](../GUIDE.md#query-parquet-and-arrow-datasets) appear with `--demo` or configured datasets.
For an Arrow IPC stream, pass `"output":"arrow"` to `read_table`, `query_table`, `read_dataset` or `query_dataset`.
The [client example](../GUIDE.md#return-an-arrow-stream) decodes the stream in Polars and Daft.

Every exposed tool is read-only. SQL runs in a restricted session that can see only the
tables selected for that call. The server applies result row, scanned row, memory,
response size, SQL length, and time limits.

Listing and metadata tools return `nextOffset` when another page is available. Pass it
as `offset` on the next call. Pages follow the catalog or table's ordering and reflect
changes made between calls. The maximum supported offset is 1,000,000. Later pages scan
past earlier entries.

Row and SQL results include `truncated` when more rows matched than the requested limit.
Use SQL `ORDER BY` when row order matters. Iceberg table scans can return rows in any
order.

## Discover a table

Call `list_namespaces` to find a namespace. The following examples show the
tool name and arguments used by an MCP client.

```json
{"name":"list_namespaces","arguments":{"limit":20}}
```

List tables in the selected namespace, then inspect the table schema.

```json
{"name":"list_tables","arguments":{"namespace":["analytics"],"limit":20}}
```

```json
{"name":"describe_table","arguments":{"namespace":["analytics"],"table":"orders"}}
```

Use the returned columns with `read_table` or `query_table`. For example, if
`orders` contains a `region` column, request a grouped result.

```json
{
  "name": "query_table",
  "arguments": {
    "namespace": ["analytics"],
    "table": "orders",
    "sql": "SELECT region, count(*) AS orders FROM lakehouse_table GROUP BY region ORDER BY orders DESC",
    "maxRows": 20
  }
}
```

## Read a saved version

Pass a `snapshotId` as a decimal string or a branch or tag as `ref` to `read_table` or
`query_table`. Find IDs and refs with `read_metadata_table`. For example, these
arguments read a tag named `release_1`:

```json
{
  "namespace": ["analytics"],
  "table": "orders",
  "ref": "release_1",
  "columns": ["order_id", "region"],
  "limit": 50
}
```

The structured content of `read_table`, `query_table` and `explain_query`
includes `identifier` and the resolved `snapshotId` for the selected table.
A request for the latest data captures the current snapshot. A request by
tag or branch also keeps the requested `ref`. Keep IDs as decimal strings
to preserve all 64 bits. A table awaiting its first snapshot returns
`snapshotId: null`.

The metadata tool also supports `metadata_log_entries`, `entries`, `all_entries`,
`files`, `data_files`, `delete_files`, `all_files`, `all_data_files`,
`all_delete_files`, `manifests`, `all_manifests`, `partitions`, and `position_deletes`.
File and manifest metadata may require access to table storage.

## Read data produced by Flink and Tableflow

Flink's Iceberg sinks and Tableflow's Iceberg output publish table snapshots. Point this
server at the same REST catalog and namespace to inspect committed data. A new call
loads the table's current metadata. Use `snapshotId` or `ref` to revisit a saved
version. Tableflow's Delta output can be read with Delta Lake tooling.

## Inspect changed rows

Use `compare_snapshots` to check recorded totals. To see which values changed even when
the row count stayed flat, pass two snapshot IDs to `read_snapshot_changes`. The range
starts **after** `from` and includes `to`. Choose an ancestor and a descendant from the
same table. Matching IDs produce an empty page.

```json
{
  "name": "read_snapshot_changes",
  "arguments": {
    "namespace": ["analytics"],
    "table": "orders",
    "from": "481600",
    "to": "481601",
    "identifierColumns": ["order_id"],
    "columns": ["order_id", "status"],
    "limit": 20
  }
}
```

The default images are `INSERT` and `DELETE`. Supply distinct primitive top-level
`identifierColumns` to pair records as `UPDATE_BEFORE` and `UPDATE_AFTER`. Choose
identifiers that uniquely identify a row in each version. Each image includes
`snapshotId`, `ordinal` and the projected `row`. An update counts as two images and
can span pages. Pass `nextOffset` as `offset` with the same selection to continue.

For an append-only range, the server reads added files one commit at a time.
It charges the recorded additions when record and byte totals reconcile, both
versions are free of delete files and the operation is an append. Each image
keeps its snapshot ID and zero-based commit ordinal.

For mixed or uncertain histories the server checks both snapshots in each parent-to-child step before scanning.
It adds their recorded row counts, including recorded delete entries, across the
range. It estimates each step’s working set from total file bytes plus 128 bytes
per data row, and applies the configured read limits to storage blocks. Choose
a shorter range for large histories. These checks require complete snapshot
summaries and a catalog that supports client-side changelog planning. Pagination
limits the response. Each request evaluates its range from the beginning.

## Inspect partitions and estimate scan cost

Call `inspect_partitions` with a table and an optional `ref` or `snapshotId`.
Use `minFiles` to find fragmented partitions and `specId` to select a partition
spec. Page with the returned `snapshotId` and `nextOffset`. Average size is
the whole number of bytes per data file. Record counts describe data files
before deletes, with delete counts shown separately.

```json
{"name":"inspect_partitions","arguments":{"namespace":["analytics"],"table":"orders","minFiles":10,"limit":20}}
```

Use `explain_query` with the same arguments as `query_table` to see `cost`
alongside the plan. The estimate adds recorded file bytes and data rows for
each table scan before filtering, partition pruning or column projection.
A metadata-only count costs zero input rows and bytes. Missing figures appear
as `null`. Compare `estimatedRows` with `maxScannedRows` to decide whether to
narrow the query. Execution enforces its own row, memory and comparison limits.

## Query a table

`query_table` takes a namespace, table name, SQL statement, and optional `limit`.
Both `read_table` and `query_table` also accept `maxRows` as an alias for `limit`.
Refer to the selected table as `lakehouse_table`:

```sql
SELECT region, count(*) AS orders
FROM lakehouse_table
GROUP BY region
ORDER BY orders DESC
```

The restricted SQL engine permits read queries against registered tables. An
`iceberg-sql` build with `maxJoinComparisons` enables general joins, subqueries and
`UNNEST`. Earlier builds support single-table reads and the simple two-table
equality join below. SQL values are
returned as JSON. 64-bit integers and decimals are strings, dates and timestamps use ISO
formats, and binary values use an object with `encoding: "base64"` and a `data` field.

Whole-table `COUNT(*)` queries use the snapshot's record count when its summary
reports zero delete files. Other queries use the configured scan budget.
Lists and structs become JSON arrays and objects. Maps use an `entries` array of
key-value pairs.

`columns` contains the output name, type, and row-object `key` for each result column. A
key matches its output name when unique. Duplicate names receive unique keys while
`name` retains the original label.


## Join two snapshots

Use the same arguments for `explain_query` and `query_table`. Register the primary
input as `lakehouse_table` and the second as `lakehouse_second` by passing its
namespace and table explicitly.

```json
{
  "name": "query_table",
  "arguments": {
    "namespace": ["analytics"],
    "table": "orders",
    "ref": "release_1",
    "secondTable": {
      "namespace": ["analytics"],
      "table": "customers",
      "snapshotId": "781900"
    },
    "sql": "SELECT a.order_id, b.name FROM lakehouse_table a JOIN lakehouse_second b ON a.customer_id = b.id ORDER BY a.order_id"
  }
}
```

Each input accepts a snapshot ID, a ref or the current snapshot by default. The
server resolves each selection separately and returns both pinned snapshot IDs.
For a self-join, both selections use the same catalog revision, so you can
compare a tag with the current snapshot from that revision. Reuse those IDs
to repeat the same read. SQL sees the data columns of these two
snapshots. Both scans share one row, comparison, memory, timeout and response
budget. On builds with the earlier SQL engine, use a direct hash join over the
two aliases with simple unquoted column names. The product of input row counts
sets the conservative comparison charge for that query.
