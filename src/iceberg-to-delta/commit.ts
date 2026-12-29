import { randomUUID } from 'node:crypto';
import type { AddFile, DeltaSchema, DeltaTable, Metadata, Protocol } from 'delta-typescript';
import type { IcebergTable } from 'iceberg-typescript/table';
import { defined } from '../errors.js';
import { deletesTag } from './deletes.js';
import type { DeletionVector } from './deletes.js';
import { addedBy, directAppend, sameEntry, type FileLayout, type LiveFile } from './files.js';
import { hasRequiredField, usesType } from './layout.js';
import { partitionText } from './partitions.js';
import { fileStatistics } from './statistics.js';
import {
  currentSnapshotId,
  metadataMarker,
  sourceConfiguration,
  stateMarker,
  transactions,
} from './target.js';

export interface CommitPlan {
  readonly schema: DeltaSchema;
  readonly layout: FileLayout;
  readonly added: readonly LiveFile[];
  /** Files in both tables whose deleted rows changed. */
  readonly changed: readonly LiveFile[];
  readonly unchanged: readonly LiveFile[];
  readonly removed: readonly AddFile[];
}

export interface CommitInput {
  readonly table: IcebergTable;
  /** The Delta table before this commit. */
  readonly delta: DeltaTable | undefined;
  readonly version: bigint;
  readonly plan: CommitPlan;
  /** New deletion vectors by data file location. */
  readonly vectors: ReadonlyMap<string, DeletionVector>;
  /** False when the commit only rewrites files, so that streaming readers can skip it. */
  readonly dataChange: boolean;
}

/** Builds the Delta log actions that bring the table to the current Iceberg snapshot. */
export function commitActions(input: CommitInput): object[] {
  const { table, delta, version, plan, vectors } = input;
  const snapshotId = currentSnapshotId(table);
  const lastUpdated = Date.now();
  const protocol = extendProtocol(delta?.protocol, {
    columnMapping: plan.layout.mode !== 'none',
    features: [
      ...(vectors.size > 0 ? ['deletionVectors'] : []),
      ...(usesType(plan.schema, 'timestamp_ntz') ? ['timestampNtz'] : []),
      ...(usesType(plan.schema, 'variant') ? ['variantType'] : []),
    ],
    writerFeatures: hasRequiredField(plan.schema) ? ['invariants'] : [],
  });
  const metaData = buildMetadata(input, protocol);
  const keepsMetadata = delta !== undefined && sameMetadata(delta.metadata, metaData);
  return [
    {
      commitInfo: {
        timestamp: lastUpdated,
        operation: 'SYNC',
        operationParameters: {
          source: 'ICEBERG',
          snapshotId: String(snapshotId),
          sourceId: table.uuid() ?? '',
          schemaId: String(table.metadata['current-schema-id'] ?? 0),
          metadataLocation: table.metadataLocation,
        },
        isBlindAppend: false,
        engineInfo: 'xtable-typescript',
        txnId: randomUUID(),
      },
    },
    ...(delta && sameProtocol(delta.protocol, protocol) ? [] : [{ protocol }]),
    ...(keepsMetadata ? [] : [{ metaData }]),
    { txn: { appId: transactions.metadata, version: metadataMarker(table.metadataLocation), lastUpdated } },
    { txn: { appId: transactions.snapshot, version: snapshotId, lastUpdated } },
    { txn: { appId: transactions.version, version, lastUpdated } },
    { txn: { appId: transactions.state, version: stateMarker(metaData, snapshotId, version), lastUpdated } },
    ...fileActions(input),
    ...refreshedFiles(input, keepsMetadata),
  ];
}

/**
 * Keeps files that Iceberg still uses safe from a VACUUM of the Delta table. Some versions of VACUUM go
 * by the age of a file and others by the time of its removal, so both have to look recent.
 */
const keepFiles = 'interval 20000 days';

function buildMetadata({ table, delta, plan }: CommitInput, protocol: Protocol): Metadata {
  const { mode, partitionColumns } = plan.layout;
  const {
    'delta.columnMapping.mode': _mode,
    'delta.columnMapping.maxColumnId': _maxColumnId,
    ...configuration
  } = delta?.metadata.configuration ?? {};
  return {
    id: delta?.metadata.id ?? randomUUID(),
    format: { provider: 'parquet', options: {} },
    schemaString: JSON.stringify(plan.schema),
    partitionColumns: partitionColumns.map(({ name }) => name),
    configuration: {
      'delta.deletedFileRetentionDuration': keepFiles,
      ...configuration,
      ...(mode !== 'none' && {
        'delta.columnMapping.mode': mode,
        'delta.columnMapping.maxColumnId': String(table.metadata['last-column-id']),
      }),
      ...(protocol.readerFeatures?.includes('deletionVectors') && { 'delta.enableDeletionVectors': 'true' }),
      ...sourceConfiguration(table),
    },
    createdTime: delta?.metadata.createdTime ?? Date.now(),
  };
}

/** Compares the parts of the metadata that a sync writes. */
function sameMetadata(before: Metadata, after: Metadata): boolean {
  const key = ({ schemaString, partitionColumns, configuration }: Metadata): string =>
    JSON.stringify([schemaString, partitionColumns, Object.entries(configuration).sort()]);
  return key(before) === key(after);
}

interface ProtocolNeeds {
  readonly columnMapping: boolean;
  /** Features that readers have to know as well. */
  readonly features: readonly string[];
  readonly writerFeatures: readonly string[];
}

/** Adds the features that the table needs now and keeps the ones of earlier versions. */
function extendProtocol(current: Protocol | undefined, needs: ProtocolNeeds): Protocol {
  const before = current?.readerFeatures ?? [];
  const hadMapping = before.includes('columnMapping') || current?.minReaderVersion === 2;
  const columnMapping = needs.columnMapping || hadMapping;
  const readerFeatures = new Set([...before, ...needs.features]);
  if (readerFeatures.size === 0) {
    return columnMapping
      ? { minReaderVersion: 2, minWriterVersion: 5 }
      : { minReaderVersion: 1, minWriterVersion: 2 };
  }
  if (columnMapping) {
    readerFeatures.add('columnMapping');
  }
  const writerFeatures = new Set([
    ...(current?.writerFeatures ?? []),
    ...readerFeatures,
    ...needs.writerFeatures,
  ]);
  return {
    minReaderVersion: 3,
    minWriterVersion: 7,
    readerFeatures: [...readerFeatures].sort(),
    writerFeatures: [...writerFeatures].sort(),
  };
}

function sameProtocol(before: Protocol, after: Protocol): boolean {
  const key = ({
    minReaderVersion,
    minWriterVersion,
    readerFeatures = [],
    writerFeatures = [],
  }: Protocol): string =>
    JSON.stringify([
      minReaderVersion,
      minWriterVersion,
      [...readerFeatures].sort(),
      [...writerFeatures].sort(),
    ]);
  return key(before) === key(after);
}

function fileActions({ plan, vectors, dataChange }: CommitInput): object[] {
  const actions: object[] = plan.removed.map((file) => removeAction(file, dataChange));
  for (const file of plan.added) {
    actions.push({ add: addFile(file, plan.layout, vectors.get(file.task.file.path), dataChange) });
  }
  for (const file of plan.changed) {
    const active = defined(file.active, 'Delta file');
    const vector = vectors.get(file.task.file.path);
    // A file with other deleted rows is a new entry, so the entry with the old rows has to go.
    const isReplaced = vector !== undefined || Boolean(active.deletionVector);
    if (isReplaced) {
      actions.push(removeAction(active, dataChange));
    }
    actions.push({ add: addFile(file, plan.layout, vector, isReplaced && dataChange) });
  }
  return actions;
}

// A path can leave and return with corrected metrics between two syncs.
// An unchanged manifest entry can reuse all of its typed statistics.
function refreshedFiles({ table, delta, plan }: CommitInput, keepsMetadata: boolean): object[] {
  const { layout, unchanged } = plan;
  if (keepsMetadata && delta && directAppend(table, delta)) {
    return [];
  }
  return unchanged.flatMap((file) => {
    const active = defined(file.active, 'Delta file');
    if (keepsMetadata && sameEntry(file)) {
      return [];
    }
    const add = addFile(file, layout, active.deletionVector ?? undefined, false);
    const moved = active.tags?.[addedBy] !== undefined && active.tags[addedBy] !== add.tags?.[addedBy];
    return !moved && add.stats === active.stats && sameValues(add.partitionValues, active.partitionValues)
      ? []
      : [{ add }];
  });
}

function sameValues(before: AddFile['partitionValues'], after: AddFile['partitionValues']): boolean {
  const names = Object.keys(before);
  return names.length === Object.keys(after).length && names.every((name) => before[name] === after[name]);
}

function addFile(
  { path, task, deletes }: LiveFile,
  { names, partitionColumns, partitionValues, statisticFields }: FileLayout,
  deletionVector: DeletionVector | undefined,
  dataChange: boolean,
): AddFile {
  const values = partitionValues(task);
  return {
    path,
    partitionValues: Object.fromEntries(
      partitionColumns.map((field) => [
        names.get(field.id) ?? field.name,
        partitionText(field, values.get(field.id)),
      ]),
    ),
    size: task.file.fileSize,
    modificationTime: task.snapshotTimestamp ?? Date.now(),
    dataChange,
    stats: fileStatistics(task.file, statisticFields, names, deletionVector !== undefined),
    ...(deletionVector && { deletionVector }),
    tags: {
      ...(deletes !== undefined && { [deletesTag]: deletes }),
      ...(task.snapshotId != null && { [addedBy]: String(task.snapshotId) }),
    },
  };
}

function removeAction(file: AddFile, dataChange: boolean): object {
  const { path, partitionValues, size, deletionVector, tags } = file;
  return {
    remove: {
      path,
      deletionTimestamp: Date.now(),
      dataChange,
      extendedFileMetadata: true,
      partitionValues,
      size,
      ...(deletionVector && { deletionVector }),
      ...(tags && { tags }),
    },
  };
}
