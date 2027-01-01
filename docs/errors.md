# Errors and warnings

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](usage.md)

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
| `INVALID_ARGUMENT` | An option or location needs a different value | Check the option named in the message and preview the sync with `dryRun: true` |
| `TABLE_NOT_FOUND` | The source table must exist at the selected location | Verify the table path or the catalog and table name |
| `VERSION_UNAVAILABLE` | The selected version requires retained history | Choose a retained [mirror pair](mirror-pairs.md) or [Hudi commit](hudi-to-iceberg.md#publish-the-previewed-commit) |
| `UNSUPPORTED_FEATURE` | The sync needs a compatible type, format version or catalog operation | Check the feature named in the message. For catalog replacements, a fresh target can use the requested layout |
| `UNREADABLE_FILE` | The two formats would read a column of a file differently | Rewrite the file that the message names, for example with OPTIMIZE |
| `CORRUPT_DATA` | Metadata or a deletion vector is damaged | Restore the table to an earlier version |
| `TARGET_CHANGED` | Another writer changed the mirror or its file protection settings | Restore `gc.enabled=false` on an Iceberg mirror or review the extra writes before rebuilding |
| `TARGET_MISMATCH` | The target moved, belongs to another table, reflects a newer source version or needs a matching Delta snapshot fingerprint | Check both locations and the source version. Choose a fresh target or [preview a rebuild](delta-to-iceberg.md#verify-a-restored-delta-table) |
| `COMMIT_CONFLICT` | Other syncs kept changing the target | Run the sync again |

`rebuild` replaces copies that this package made. Tables of your own at the
target stay as they are.

Storage and catalog errors retain their original types. Import `getDeltaErrorCode`
from `delta-typescript` or `getIcebergErrorCode` from `iceberg-typescript`.
Declare each library you import directly in your own project.

## Warnings

A sync that succeeds can add `warnings` to its result:

- Files with INT96 timestamps. Spark reads them, and some other Iceberg readers
  ask for the newer timestamp types.
- Partition times with an implicit time zone, which use UTC.
- Partition columns of type `double` or `float`, which PyIceberg reads with less
  precision.
- Data files outside of the Delta table, which Delta reads by absolute path.
- Cleanup that can wait, such as old snapshots or a checkpoint. The next sync
  tries again.
