export class ResponseSizeError extends Error {
  constructor(maxBytes: number) {
    super(
      `The result exceeds the ${maxBytes}-byte response budget. Select fewer columns or rows.`,
    );
    this.name = 'ResponseSizeError';
  }
}

export function isResponseSizeError(error: unknown): error is ResponseSizeError {
  return error instanceof ResponseSizeError;
}
