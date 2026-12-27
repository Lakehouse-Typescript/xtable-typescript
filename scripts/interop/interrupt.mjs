// Preloaded only in the writer subprocess. Exit without running finally blocks.
import process from 'node:process';
import { FileStorage } from 'delta-typescript';
import { LocalTable } from 'iceberg-typescript/table';

const stop = () => process.exit(86);
if (process.env.XTABLE_INTERRUPT === 'iceberg') {
  const transaction = LocalTable.prototype.transaction;
  LocalTable.prototype.transaction = function (work, options) {
    return transaction.call(
      this,
      async (draft) => {
        await work(draft);
        stop();
      },
      options,
    );
  };
} else {
  const create = FileStorage.prototype.create;
  FileStorage.prototype.create = async function (key, ...args) {
    const commit = /^_delta_log\/\d{20}\.json$/.test(key);
    if (commit && process.env.XTABLE_INTERRUPT === 'before-log') {
      stop();
    }
    const written = await create.call(this, key, ...args);
    if (commit && written && process.env.XTABLE_INTERRUPT === 'after-log') {
      stop();
    }
    return written;
  };
}
