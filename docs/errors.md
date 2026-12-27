# Errors and warnings

Use the stable `code` of an `XTableError` to decide how to recover.
For example, preview a replacement after a change to the target.

```ts
import { getXTableErrorCode, syncDeltaToIceberg } from 'xtable-typescript';

try {
  await syncDeltaToIceberg('/lake/orders');
} catch (error) {
  if (getXTableErrorCode(error) === 'TARGET_CHANGED') {
    const plan = await syncDeltaToIceberg('/lake/orders', { rebuild: true, dryRun: true });
    console.log(plan.metadataLocation, plan.filesAdded);
  } else {
    throw error;
  }
}
```

| Code | Meaning | What to do |
| --- | --- | --- |
| `INVALID_ARGUMENT` | An option or location has a value that the sync cannot use | Follow the message |
| `TABLE_NOT_FOUND` | The source table does not exist | Check the location or the name |
| `UNSUPPORTED_FEATURE` | The sync needs a compatible type, format version or catalog operation | Follow the message. For catalog replacements, a fresh target can use the requested layout |
| `UNREADABLE_FILE` | The two formats would read a column of a file differently | Rewrite the file that the message names, for example with OPTIMIZE |
| `CORRUPT_DATA` | Metadata or a deletion vector is damaged | Restore the table to an earlier version |
| `TARGET_CHANGED` | Another writer changed the mirror or its file protection settings | Restore `gc.enabled=false` on an Iceberg mirror or review the extra writes before rebuilding |
| `TARGET_MISMATCH` | The target moved, belongs to another table or already reflects a newer source version | Check both locations and the source version. Choose a fresh target or rebuild an existing mirror intentionally |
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
