# Tools and queries

On this page

- [Discover a table](#discover-a-table)
- [Read a saved version](#read-a-saved-version)
- [Read data produced by Flink and Tableflow](#read-data-produced-by-flink-and-tableflow)
- [Query a table](#query-a-table)

| Tool | What it returns |
| --- | --- |
| `list_namespaces` | A page of namespaces below a parent, or top-level namespaces. |
| `list_tables` | A page of table identifiers in one namespace. |
| `describe_table` | Schema, partition spec, properties, refs, and current snapshot. |
| `read_table` | Bounded rows with optional columns, snapshot ID, or branch or tag. |
| `explain_query` | Operator tree for the selected table and SQL, with optional `snapshotId` or `ref`. |
| `compare_snapshots` | Schema IDs and changes in recorded row, file and byte totals. Pass `from` and `to` as snapshot ID strings. Missing totals yield `null`. Row totals describe data files before delete application. |
| `query_table` | Bounded read-only SQL results from one selected table or snapshot. |
| `read_metadata_table` | Iceberg metadata such as snapshots, refs, files, manifests, and partitions. |

Every exposed tool is read-only. SQL runs in a restricted session that can see only the
table selected for that call. The server applies result row, scanned row, memory,
response size, SQL length, and time limits.

`list_namespaces`, `list_tables`, and `read_metadata_table` return as many complete
entries as the requested limit and response byte budget allow. Pass `nextOffset` as
`offset` on the next call, even when `count` is smaller than the requested limit.
Stop when `nextOffset` is `null`. If the first entry cannot fit, the tool returns a
size error. Increase `LAKEHOUSE_MCP_MAX_RESPONSE_BYTES` to read that entry.

Pages follow the catalog or table's ordering and reflect changes made between calls.
The maximum supported offset is 1,000,000. Later pages scan past earlier entries.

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

The metadata tool also supports `metadata_log_entries`, `entries`, `all_entries`,
`files`, `data_files`, `delete_files`, `all_files`, `all_data_files`,
`all_delete_files`, `manifests`, `all_manifests`, `partitions`, and `position_deletes`.
File and manifest metadata may require access to table storage.

## Read data produced by Flink and Tableflow

Flink's Iceberg sinks and Tableflow's Iceberg output publish table snapshots. Point this
server at the same REST catalog and namespace to inspect committed data. A new call
loads the table's current metadata. Use `snapshotId` or `ref` to revisit a saved
version. Tableflow's Delta output can be read with Delta Lake tooling.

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

The restricted SQL engine permits read queries against the registered table. Joins,
subqueries, and `UNNEST` require an `iceberg-sql` version that supports
`maxJoinComparisons`. Earlier versions support single-table queries. SQL values are
returned as JSON. 64-bit integers and decimals are strings, dates and timestamps use ISO
formats, and binary values use an object with `encoding: "base64"` and a `data` field.

Whole-table `COUNT(*)` queries use the snapshot's record count when its summary
reports zero delete files. Other queries use the configured scan budget.
Lists and structs become JSON arrays and objects. Maps use an `entries` array of
key-value pairs.

`columns` contains the output name, type, and row-object `key` for each result column. A
key matches its output name when unique. Duplicate names receive unique keys while
`name` retains the original label.
