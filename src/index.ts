#!/usr/bin/env node

import { serveStdio } from '@modelcontextprotocol/server/stdio';
import { loadConfig } from './config.js';
import { safeErrorMessage } from './format.js';
import { createServer } from './server.js';

try {
  const config = loadConfig();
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
