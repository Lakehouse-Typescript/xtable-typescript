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
