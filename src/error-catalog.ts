import { XTableError } from './errors.js';

export { XTableError, getXTableErrorCode } from './errors.js';
export type { XTableErrorCode } from './errors.js';

/** Match XTableError and optionally narrow its code. */
export function isXTableError<Code extends XTableError['code']>(
  error: unknown,
  code: Code,
  ...others: Code[]
): error is XTableError & { readonly code: Code };
export function isXTableError(error: unknown, ...codes: XTableError['code'][]): error is XTableError;
export function isXTableError(error: unknown, ...codes: XTableError['code'][]): error is XTableError {
  return error instanceof XTableError && (codes.length === 0 || codes.includes(error.code));
}
