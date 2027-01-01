#!/usr/bin/env node

import { createRequire } from 'node:module';
import { serveStdio } from '@modelcontextprotocol/server/stdio';
import { loadConfig, loadDatasetConfig } from './config.js';
import { indexDatasets } from './datasets/registry.js';
import { loadDatasets } from './datasets/files.js';
import { safeErrorMessage } from './format.js';
import { createServer } from './server.js';

const option = process.argv[2];
if (option === '--help' || option === '-h') {
  console.log(`Usage: lakehouse-mcp [--demo] [--datasets FILE] | --help | --version

Start the MCP server over stdio. For REST catalogs, set ICEBERG_CATALOG_URL.
For AWS Glue, set ICEBERG_CATALOG_TYPE=aws-glue.
Use --demo for analytics.orders, analytics.stores, Parquet refunds and Arrow shipments.
Use --datasets FILE for named Parquet and Arrow datasets, alone or alongside a catalog.

  -h, --help     Show this help
  -v, --version  Print the installed version

Example:
  lakehouse-mcp --demo
  lakehouse-mcp --datasets datasets.json

Configuration: https://github.com/Lakehouse-Typescript/lakehouse-mcp/blob/main/docs/configuration.md`);
} else if (option === '--version' || option === '-v') {
  console.log(createRequire(import.meta.url)('../package.json').version);
} else {
  await start(process.argv.slice(2));
}

async function start(args: string[]) {
  let demo = false;
  let path: string | undefined;
  for (let i = 0; i < args.length; i++) {
    const flag = args[i];
    if (flag === '--demo' && !demo) {
      demo = true;
    } else if (flag === '--datasets' && path === undefined && args[i + 1] && !args[i + 1]!.startsWith('-')) {
      path = args[++i];
    } else {
      const reason = flag === '--datasets' ? 'Expected one --datasets FILE' : `Unknown argument ${flag}`;
      console.error(`lakehouse-mcp: ${reason}. Run lakehouse-mcp --help for usage.`);
      process.exitCode = 2;
      return;
    }
  }
  try {
    const datasets = path ? await loadDatasets(path) : [];
    const catalog = process.env.ICEBERG_CATALOG_TYPE?.trim() || process.env.ICEBERG_CATALOG_URL?.trim();
    let config;
    if (demo || catalog || !path) {
      const base = demo ? await (await import('./demo.js')).demoConfig() : loadConfig();
      config = { ...base, datasets: [...(base.datasets ?? []), ...datasets] };
    } else {
      config = loadDatasetConfig(datasets);
    }
    // Catch duplicate names across the manifest and demo before accepting a client.
    indexDatasets(config.datasets ?? []);
    serveStdio(
      () => createServer(config),
      {
        onerror(error) {
          console.error(safeErrorMessage(error, config.secrets));
        },
      },
    );
  } catch (error) {
    const message = safeErrorMessage(error, []);
    console.error(message);
    process.exitCode = 1;
  }
}
