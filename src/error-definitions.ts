export class ResponseSizeError extends Error {
  constructor(maxBytes: number, hint = 'Select fewer columns or rows.') {
    super(`The result exceeds the ${maxBytes}-byte response budget. ${hint}`);
    this.name = 'ResponseSizeError';
  }
}
