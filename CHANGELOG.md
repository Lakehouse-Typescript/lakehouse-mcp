# Changelog

## 0.2.0 — 2026-12-16

- Add offset pagination for catalog listings and metadata tables.
- Read table rows and SQL results from selected snapshots, branches, and tags.
- Expose Iceberg file, manifest, partition, history, and reference metadata.
- Report result truncation and preserve SQL decimal, timestamp, binary, and nested values in JSON.
- Update compatible Iceberg client and SQL engine dependencies.

## 0.1.0

- Add stdio access to Iceberg catalog namespaces and tables.
- Add bounded table reads, read-only SQL, and Iceberg metadata inspection.
- Add catalog authentication, request limits, and secret redaction.
- Add cloud credential chains for S3, Google Cloud Storage, and Azure.
- Add SigV4 access to AWS Glue catalogs.
- Add a local start command for stdio clients.
