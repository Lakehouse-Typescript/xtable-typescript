import type { DeltaField, DeltaSchema, DeltaTable, DeltaType } from 'delta-typescript';
import { XTableError } from '../errors.js';
import { allFields, nestedFields } from '../iceberg-schema.js';
import type { IcebergField, IcebergFieldType } from '../iceberg-schema.js';
import { decimalType } from '../values.js';
import type { FileColumns } from './columns.js';

export type MappingMode = 'none' | 'name' | 'id';

/** How Delta readers find the columns of a table in its data files. */
export interface ColumnLayout {
  readonly mode: MappingMode;
  /** Name for data files, statistics and partition values, by field ID. */
  readonly names: ReadonlyMap<number, string>;
}

/** Characters that Delta column names can only have with column mapping. */
const reservedCharacters = /[ ,;{}()\n\t=]/;

/** Chooses the simplest column mapping that reads every file as Iceberg does. */
export function chooseLayout(fields: readonly IcebergField[], files: readonly FileColumns[]): ColumnLayout {
  const chooser = new LayoutChooser(files);
  chooser.struct(fields);
  const { names, stable } = chooser;
  if (stable) {
    const plain = allFields(fields).every(
      ({ id, name }) => names.get(id) === name && !reservedCharacters.test(name),
    );
    return { mode: plain ? 'none' : 'name', names };
  }
  const unidentified = files.find((file) => !file.hasIds);
  if (unidentified) {
    throw new XTableError(
      'UNREADABLE_FILE',
      `${unidentified.path} has no field IDs, and other files store its columns under different names`,
    );
  }
  return { mode: 'id', names };
}

class LayoutChooser {
  readonly names = new Map<number, string>();
  /** Every file stores each column under the chosen name. */
  stable = true;

  constructor(readonly files: readonly FileColumns[]) {}

  struct(fields: readonly IcebergField[]): void {
    const stored = new Map(fields.map((field) => [field.id, this.#storedNames(field)]));
    const used = new Set([...stored.values()].flat().map((name) => name.toLowerCase()));
    const reserved = new Set([...used, ...fields.map((field) => field.name.toLowerCase())]);
    const taken = new Set<string>();
    for (const field of fields) {
      const [only, ...others] = stored.get(field.id) ?? [];
      const free = only ?? (used.has(field.name.toLowerCase()) ? undefined : field.name);
      const unique =
        free !== undefined &&
        others.length === 0 &&
        !taken.has(free.toLowerCase()) &&
        !this.#isTaken(field, free);
      this.stable &&= unique || only === undefined;
      const name = unique ? free : this.#physicalName(field.id, reserved);
      reserved.add(name.toLowerCase());
      taken.add(name.toLowerCase());
      this.names.set(field.id, name);
      this.#nested(field.type);
    }
  }

  // A generated name must stay absent from old files that lack this ID.
  // A dropped column may already use the conventional col-N spelling.
  #physicalName(id: number, reserved: ReadonlySet<string>): string {
    const base = 'col-' + id;
    let name = base;
    for (let i = 1; reserved.has(name) || this.files.some((file) => file.siblings.get(id)?.has(name)); i++) {
      name = base + '_' + i;
    }
    return name;
  }

  #storedNames({ id }: IcebergField): string[] {
    return [...new Set(this.files.flatMap(({ names }) => names.get(id) ?? []))];
  }

  /** A file without the column must not have another one under its name. */
  #isTaken({ id }: IcebergField, name: string): boolean {
    return this.files.some((file) => !fileMatches(file, id, name));
  }

  #nested(type: IcebergFieldType): void {
    for (const fields of nestedFields(type)) {
      this.struct(fields);
    }
  }
}

function fileMatches({ names, siblings }: FileColumns, id: number, name: string): boolean {
  return names.has(id) ? names.get(id) === name : !siblings.get(id)?.has(name.toLowerCase());
}

/** Tells whether a new file fits a layout that was chosen without it. */
export function fitsLayout(
  fields: readonly IcebergField[],
  { mode, names }: ColumnLayout,
  file: FileColumns,
): boolean {
  return mode === 'id'
    ? file.hasIds
    : allFields(fields).every(({ id, name }) => fileMatches(file, id, names.get(id) ?? name));
}

/** Reads the layout that an earlier sync chose for the same schema. */
export function currentLayout(delta: DeltaTable, fields: readonly IcebergField[]): ColumnLayout | undefined {
  const mode = delta.metadata.configuration['delta.columnMapping.mode'] ?? 'none';
  if (mode === 'none') {
    return { mode, names: new Map(allFields(fields).map(({ id, name }) => [id, name])) };
  }
  if (mode !== 'name' && mode !== 'id') {
    return;
  }
  const names = new Map<number, string>();
  collectPhysicalNames(delta.schema, names);
  return allFields(fields).every(({ id }) => names.has(id)) ? { mode, names } : undefined;
}

function collectPhysicalNames(type: DeltaType, names: Map<number, string>): void {
  if (typeof type === 'string') {
    return;
  }
  if (type.type === 'array') {
    collectPhysicalNames(type.elementType, names);
  } else if (type.type === 'map') {
    collectPhysicalNames(type.keyType, names);
    collectPhysicalNames(type.valueType, names);
  } else {
    for (const field of type.fields) {
      const { 'delta.columnMapping.id': id, 'delta.columnMapping.physicalName': name } = field.metadata;
      if (typeof id === 'number' && typeof name === 'string') {
        names.set(id, name);
      }
      collectPhysicalNames(field.type, names);
    }
  }
}

const primitives: Readonly<Record<string, string>> = {
  boolean: 'boolean',
  int: 'integer',
  long: 'long',
  float: 'float',
  double: 'double',
  date: 'date',
  timestamptz: 'timestamp',
  timestamp: 'timestamp_ntz',
  string: 'string',
  binary: 'binary',
  uuid: 'binary',
  variant: 'variant',
};

export function deltaSchema(fields: readonly IcebergField[], layout: ColumnLayout): DeltaSchema {
  return deltaStruct(fields, layout, '');
}

function deltaStruct(fields: readonly IcebergField[], layout: ColumnLayout, parent: string): DeltaSchema {
  const seen = new Map<string, string>();
  return {
    type: 'struct',
    fields: fields.map((field): DeltaField => {
      const path = parent + field.name;
      const twin = seen.get(field.name.toLowerCase());
      if (twin !== undefined) {
        throw new XTableError(
          'UNSUPPORTED_FEATURE',
          `Columns '${twin}' and '${path}' differ only in upper and lower case, which Delta does not allow`,
        );
      }
      seen.set(field.name.toLowerCase(), path);
      return {
        name: field.name,
        type: deltaType(field.type, layout, path),
        nullable: !field.required,
        metadata: {
          ...(field.doc !== undefined && field.doc !== '' && { comment: field.doc }),
          ...(layout.mode !== 'none' && {
            'delta.columnMapping.id': field.id,
            'delta.columnMapping.physicalName': layout.names.get(field.id) ?? field.name,
          }),
        },
      };
    }),
  };
}

function deltaType(type: IcebergFieldType, layout: ColumnLayout, path: string): DeltaType {
  if (typeof type === 'string') {
    const primitive = Object.hasOwn(primitives, type) ? primitives[type] : undefined;
    const decimal = decimalType(type);
    if (primitive === undefined && !decimal && !type.startsWith('fixed[')) {
      throw new XTableError(
        'UNSUPPORTED_FEATURE',
        `Column '${path}' has type ${type}, which Delta does not have`,
      );
    }
    return primitive ?? (decimal ? `decimal(${decimal.precision},${decimal.scale})` : 'binary');
  }
  switch (type.type) {
    case 'struct':
      return deltaStruct(type.fields, layout, `${path}.`);
    case 'list':
      return {
        type: 'array',
        elementType: deltaType(type.element, layout, `${path}.element`),
        containsNull: !type['element-required'],
      };
    case 'map':
      return {
        type: 'map',
        keyType: deltaType(type.key, layout, `${path}.key`),
        valueType: deltaType(type.value, layout, `${path}.value`),
        valueContainsNull: !type['value-required'],
      };
    default:
      throw new XTableError(
        'UNSUPPORTED_FEATURE',
        `Column '${path}' has a type that Delta does not have: ${JSON.stringify(type)}`,
      );
  }
}

/** Tells whether a column or a part of one has the given primitive type. */
export function usesType(type: DeltaType, name: string): boolean {
  if (typeof type === 'string') {
    return type === name;
  }
  switch (type.type) {
    case 'struct':
      return type.fields.some((field) => usesType(field.type, name));
    case 'array':
      return usesType(type.elementType, name);
    default:
      return usesType(type.keyType, name) || usesType(type.valueType, name);
  }
}

/** Tells whether the schema has a NOT NULL column, which Delta checks as an invariant. */
export function hasRequiredField(type: DeltaType): boolean {
  if (typeof type === 'string') {
    return false;
  }
  switch (type.type) {
    case 'struct':
      return type.fields.some((field) => !field.nullable || hasRequiredField(field.type));
    case 'array':
      return hasRequiredField(type.elementType);
    default:
      return hasRequiredField(type.keyType) || hasRequiredField(type.valueType);
  }
}
