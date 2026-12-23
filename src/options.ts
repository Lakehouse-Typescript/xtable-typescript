import { XTableError, getXTableErrorCode } from './errors.js';
import type { SyncOptions } from './types.js';

const defaultConcurrency = 16;
const commitAttempts = 5;

export type Checked<Options extends SyncOptions> = Omit<Options, 'signal' | 'concurrency'> & {
  readonly concurrency: number;
  readonly signal: AbortSignal | undefined;
};

export function checkSyncOptions<Options extends SyncOptions>(options: Options): Checked<Options> {
  const { concurrency = defaultConcurrency, signal } = options;
  if (!Number.isSafeInteger(concurrency) || concurrency < 1) {
    throw new XTableError('INVALID_ARGUMENT', 'concurrency must be a positive integer');
  }
  return { ...options, concurrency, signal };
}

/** Runs a sync again from the start while other writers get in between. */
export async function retryConflicts<Result>(
  signal: AbortSignal | undefined,
  sync: () => Promise<Result>,
): Promise<Result> {
  for (let attempt = 1; ; attempt++) {
    signal?.throwIfAborted();
    try {
      return await sync();
    } catch (error) {
      if (getXTableErrorCode(error) !== 'COMMIT_CONFLICT' || attempt === commitAttempts) {
        throw error;
      }
    }
  }
}
