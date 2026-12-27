import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  ResponseSizeError, isResponseSizeError,
} from 'lakehouse-mcp/errors';

test('isResponseSizeError matches the public class', () => {
  const error = new ResponseSizeError(1024);
  assert.ok(isResponseSizeError(error));
  assert.equal(isResponseSizeError(new Error(error.message)), false);
  assert.equal(isResponseSizeError(null), false);
});
