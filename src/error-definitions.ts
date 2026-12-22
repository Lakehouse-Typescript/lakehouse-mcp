export class ResponseSizeError extends Error {
  constructor(maxBytes: number) {
    super(
      `The result exceeds the ${maxBytes}-byte response budget. Select fewer columns or rows.`,
    );
    this.name = 'ResponseSizeError';
  }
}
