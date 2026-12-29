#!/usr/bin/env node

import { createRequire } from 'node:module';
import { serveStdio } from '@modelcontextprotocol/server/stdio';
import { loadConfig } from './config.js';
import { safeErrorMessage } from './format.js';
import { createServer } from './server.js';

const option = process.argv[2];
if (option === '--help' || option === '-h') {
  console.log(`Usage: lakehouse-mcp [--demo | --help | --version]

Start the MCP server over stdio. For REST catalogs, set ICEBERG_CATALOG_URL.
For AWS Glue, set ICEBERG_CATALOG_TYPE=aws-glue.
Use --demo for a temporary offline catalog with analytics.orders and analytics.stores.

  -h, --help     Show this help
  -v, --version  Print the package version

Example:
  lakehouse-mcp --demo

Configuration: https://github.com/Lakehouse-Typescript/lakehouse-mcp/blob/main/docs/configuration.md`);
} else if (option === '--version' || option === '-v') {
  console.log(createRequire(import.meta.url)('../package.json').version);
} else if (option !== undefined && (option !== '--demo' || process.argv.length !== 3)) {
  console.error(`lakehouse-mcp: Unknown argument ${option === '--demo' ? process.argv[3] : option}. Run lakehouse-mcp --help for usage.`);
  process.exitCode = 2;
} else {
  await start();
}

async function start() {
  try {
    const config = option === '--demo'
      ? await (await import('./demo.js')).demoConfig()
      : loadConfig();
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
