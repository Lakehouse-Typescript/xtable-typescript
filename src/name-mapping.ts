import { parseNameMapping } from 'iceberg-typescript/table';
import type { NameMappingField } from 'iceberg-typescript/table';
import type { DeepReadonly } from 'iceberg-typescript';

export const nameMappingProperty = 'schema.name-mapping.default';

export type NameMapping = readonly DeepReadonly<NameMappingField>[];

export function readNameMapping(properties: Readonly<Record<string, string>>): NameMapping {
  const text = properties[nameMappingProperty];
  return text === undefined ? [] : parseNameMapping(text);
}

/** Collects the storage name of every mapped field ID. */
export function mappedNames(mapping: NameMapping, names = new Map<number, string>()): Map<number, string> {
  for (const { 'field-id': id, names: [name] = [], fields } of mapping) {
    if (id !== undefined && name !== undefined) {
      names.set(id, name);
    }
    mappedNames(fields ?? [], names);
  }
  return names;
}

/**
 * Adds the fields that only `older` maps, so earlier snapshots stay readable. A field whose storage
 * name now belongs to another field ID cannot be kept.
 */
export function extendNameMapping(current: NameMapping, older: NameMapping): NameMapping {
  const olderById = new Map(older.map((field) => [field['field-id'], field]));
  const ids = new Set(current.map((field) => field['field-id']));
  const names = new Set(current.flatMap((field) => field.names));
  const extended = current.map((field) => {
    const match = olderById.get(field['field-id']);
    const fields = extendNameMapping(field.fields ?? [], match?.fields ?? []);
    return fields.length > 0 ? { ...field, fields } : field;
  });
  const retired = older.filter(
    (field) => !ids.has(field['field-id']) && field.names.every((name) => !names.has(name)),
  );
  return [...extended, ...retired];
}

/** A column of a data file with the columns inside of it. */
export interface StoredColumn {
  readonly name: string;
  readonly children: readonly StoredColumn[];
}

/** Larger IDs mark columns to ignore. Tables assign their own IDs from 1 up. */
const largestTableId = 1_999_999_999;

/**
 * Maps the columns that only the data file has, such as row IDs of Delta's row tracking, to IDs
 * that the schema never uses. Some Iceberg readers refuse a file with an unmapped column.
 */
export function ignoreOtherColumns(mapping: NameMapping, columns: readonly StoredColumn[]): NameMapping {
  let last: number | undefined;
  const nextId = (): number => {
    last ??= [...mappedNames(mapping).keys()].reduce((id, largest) => Math.max(id, largest), largestTableId);
    return ++last;
  };
  const cover = (level: NameMapping, stored: readonly StoredColumn[]): NameMapping => {
    const byName = new Map(stored.map((column) => [column.name, column]));
    const known = level.map((field) => {
      const column = field.names.map((name) => byName.get(name)).find((match) => match !== undefined);
      if (!column?.children.length) {
        return field;
      }
      const fields = cover(field.fields ?? [], childColumns(column));
      return fields !== field.fields && fields.length > 0 ? { ...field, fields } : field;
    });
    const names = new Set(level.flatMap((field) => field.names));
    const others = stored.flatMap((column) => {
      if (names.has(column.name)) {
        return [];
      }
      const field = { names: [column.name], 'field-id': nextId() };
      const fields = cover([], childColumns(column));
      return [fields.length > 0 ? { ...field, fields } : field];
    });
    const isSame = others.length === 0 && known.every((field, index) => field === level[index]);
    return isSame ? level : [...known, ...others];
  };
  return cover(mapping, columns);
}

/** Skips the repeated group between a list or map and its entries. */
function childColumns({ children }: StoredColumn): readonly StoredColumn[] {
  const [group, ...others] = children;
  if (!group || others.length > 0 || !('repetition' in group) || group.repetition !== 'repeated') {
    return children;
  }
  return group.children.length === 1
    ? group.children.map((column) => ({ ...column, name: 'element' }))
    : group.children;
}
