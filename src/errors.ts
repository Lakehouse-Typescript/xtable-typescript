export type XTableErrorCode =
  | 'INVALID_ARGUMENT'
  | 'TABLE_NOT_FOUND'
  | 'VERSION_UNAVAILABLE'
  | 'UNSUPPORTED_FEATURE'
  | 'UNREADABLE_FILE'
  | 'CORRUPT_DATA'
  | 'TARGET_CHANGED'
  | 'TARGET_MISMATCH'
  | 'COMMIT_CONFLICT';

const codes: Readonly<Record<XTableErrorCode, true>> = {
  INVALID_ARGUMENT: true,
  TABLE_NOT_FOUND: true,
  VERSION_UNAVAILABLE: true,
  UNSUPPORTED_FEATURE: true,
  UNREADABLE_FILE: true,
  CORRUPT_DATA: true,
  TARGET_CHANGED: true,
  TARGET_MISMATCH: true,
  COMMIT_CONFLICT: true,
};

/** Error with a stable `code` that programs can switch on. */
export class XTableError extends Error {
  constructor(
    readonly code: XTableErrorCode,
    message: string,
    options?: ErrorOptions,
  ) {
    super(message, options);
    this.name = 'XTableError';
  }
}

/** Reads the code of an xtable error, including one that crossed a bundle boundary. */
export function getXTableErrorCode(error: unknown): XTableErrorCode | undefined {
  if (!(error instanceof Error) || error.name !== 'XTableError' || !('code' in error)) {
    return;
  }
  const { code } = error;
  return typeof code === 'string' && isXTableErrorCode(code) ? code : undefined;
}

function isXTableErrorCode(code: string): code is XTableErrorCode {
  return Object.hasOwn(codes, code);
}

export function defined<T>(value: T | null | undefined, what: string): T {
  if (value === undefined || value === null) {
    throw new XTableError('CORRUPT_DATA', `Missing ${what}`);
  }
  return value;
}

export function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

export function countOf(amount: number, noun: string): string {
  return `${amount} ${noun}${amount === 1 ? '' : 's'}`;
}
