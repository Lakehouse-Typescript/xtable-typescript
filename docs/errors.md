# Errors and warnings

Every error of this package is an `XTableError` with a stable `code`:

```ts
import { getXTableErrorCode, syncDeltaToIceberg } from 'xtable-typescript';

try {
  await syncDeltaToIceberg('/lake/orders');
} catch (error) {
  if (getXTableErrorCode(error) === 'TARGET_CHANGED') {
    await syncDeltaToIceberg('/lake/orders', { rebuild: true });
  } else {
    throw error;
  }
}
```

| Code | Meaning | What to do |
| --- | --- | --- |
| `INVALID_ARGUMENT` | An option or location has a value that the sync cannot use | Follow the message |
| `TABLE_NOT_FOUND` | The source table does not exist | Check the location or the name |
| `UNSUPPORTED_FEATURE` | One of the formats has no counterpart for a type or feature | Change the column or feature that the message names |
| `UNREADABLE_FILE` | The two formats would read a column of a file differently | Rewrite the file that the message names, for example with OPTIMIZE |
| `CORRUPT_DATA` | Metadata or a deletion vector is damaged | Restore the table to an earlier version |
| `TARGET_CHANGED` | Another writer added or removed rows in the copy | Sync with `rebuild` to match the source again |
| `TARGET_MISMATCH` | The target belongs to another table, or it moved | Choose another target, or sync with `rebuild` when it is a copy that you want to replace |
| `COMMIT_CONFLICT` | Other syncs kept changing the target | Run the sync again |

`rebuild` replaces copies that this package made. Tables of your own at the
target stay as they are.

Storage and catalog errors keep the type of the library that they come from. Use
`getDeltaErrorCode` and `getIcebergErrorCode` for them.

## Warnings

A sync that succeeds can add `warnings` to its result:

- Files with INT96 timestamps. Spark reads them, and some other Iceberg readers
  ask for the newer timestamp types.
- Partition times that name no time zone, which are read as UTC.
- Partition columns of type `double` or `float`, which PyIceberg reads with less
  precision.
- Data files outside of the Delta table, which Delta reads by absolute path.
- Cleanup that can wait, such as old snapshots or a checkpoint. The next sync
  tries again.
