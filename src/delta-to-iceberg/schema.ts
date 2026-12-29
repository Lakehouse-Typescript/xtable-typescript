import type { DeltaArray, DeltaField, DeltaMap, DeltaSchema, DeltaTable, DeltaType } from 'delta-typescript';
import type { Field, IcebergType, Primitive } from 'iceberg-typescript/metadata';
import { XTableError } from '../errors.js';
import type { IcebergField, IcebergFieldType } from '../iceberg-schema.js';
import { isRecord } from '../json.js';
import { extendNameMapping, mappedNames } from '../name-mapping.js';
import type { NameMapping } from '../name-mapping.js';
import { decimalType } from '../values.js';

/** The parts of an existing Iceberg table that field IDs depend on. */
export interface ExistingSchema {
  readonly fields: readonly IcebergField[];
  readonly lastColumnId: number;
  readonly mapping: NameMapping;
}

export interface SchemaPlan {
  readonly fields: readonly Field[];
  readonly mapping: NameMapping;
  /** Name in data files of each struct field, by field ID. */
  readonly storageNames: ReadonlyMap<number, string>;
  readonly partitionFields: readonly PartitionColumn[];
  /** How Delta readers find columns in data files. */
  readonly match: 'name' | 'id';
  /** Files already in the target may hold a column that got a new field ID, so they need another check. */
  readonly replaced: boolean;
  /** At least one column has another field ID than in Delta. */
  readonly renumbered: boolean;
}

export interface PartitionColumn {
  readonly id: number;
  readonly name: string;
  readonly type: string;
  /** Key of the column in the partition values of the Delta log. */
  readonly storageName: string;
}

export function planSchema(
  delta: Pick<DeltaTable, 'schema' | 'metadata'>,
  existing: ExistingSchema | undefined,
  formatVersion: number,
  reserved: ReadonlySet<number> = new Set(),
): SchemaPlan {
  const mode = delta.metadata.configuration['delta.columnMapping.mode'] ?? 'none';
  const largestId = Number(delta.metadata.configuration['delta.columnMapping.maxColumnId'] ?? 0);
  const planner = new SchemaPlanner(mode, existing, formatVersion);
  const { fields, mapping } = planner.struct(delta.schema, existing?.fields, '');
  planner.assignIds(largestId, mode === 'id' ? new Set() : reserved);
  const storageNames = mappedNames(mapping);
  const partitionFields = delta.metadata.partitionColumns.map((column) => {
    const field = fields.find(({ name }) => name === column);
    if (!field || typeof field.type !== 'string') {
      throw new XTableError('CORRUPT_DATA', `Invalid Delta partition column: ${column}`);
    }
    if (field.type === 'binary' || field.type === 'variant') {
      throw new XTableError('UNSUPPORTED_FEATURE', `Partition column ${column} has type ${field.type}`);
    }
    return {
      id: field.id,
      name: column,
      type: field.type,
      storageName: storageNames.get(field.id) ?? column,
    };
  });
  return {
    fields,
    mapping: extendNameMapping(mapping, existing?.mapping ?? []),
    storageNames,
    partitionFields,
    match: mode === 'id' ? 'id' : 'name',
    replaced: planner.replaced,
    renumbered: planner.renumbered,
  };
}

interface PlannedStruct {
  readonly fields: Field[];
  readonly mapping: MutableMapping[];
}

interface MutableMapping {
  names: string[];
  'field-id': number;
  fields?: MutableMapping[];
}

interface PlannedType {
  readonly type: IcebergType;
  readonly mapping: MutableMapping[];
}

/** An ID to assign once the IDs that Delta or the existing table chose are known. */
interface PendingId {
  readonly preferred: number | undefined;
  readonly previous: number | undefined;
  readonly path: string;
  assign(id: number): void;
}

class SchemaPlanner {
  replaced = false;
  renumbered = false;
  readonly #mode: string;
  readonly #names: ReadonlyMap<number, string>;
  /** Names of all columns that files of the target have, with columns that the schema dropped. */
  readonly #siblings = new Map<number, ReadonlySet<string>>();
  readonly #lastColumnId: number;
  readonly #formatVersion: number;
  readonly #fields: PendingId[] = [];
  readonly #elements: PendingId[] = [];

  constructor(mode: string, existing: ExistingSchema | undefined, formatVersion: number) {
    this.#mode = mode;
    this.#names = mappedNames(existing?.mapping ?? []);
    // A nested name in one struct cannot replace a field in another struct.
    const remember = (level: NameMapping) => {
      const names = new Set(level.flatMap((field) => field.names.map((name) => name.toLowerCase())));
      for (const field of level) {
        const id = field['field-id'];
        if (id !== undefined) {
          this.#siblings.set(id, names);
        }
        if (field.fields) {
          remember(field.fields);
        }
      }
    };
    if (existing) {
      remember(existing.mapping);
    }
    this.#lastColumnId = existing?.lastColumnId ?? 0;
    this.#formatVersion = formatVersion;
  }

  struct(schema: DeltaSchema, previous: readonly IcebergField[] | undefined, parent: string): PlannedStruct {
    const previousByName = new Map(
      previous?.map((field) => [this.#names.get(field.id) ?? field.name, field]),
    );
    const siblings = previous?.[0] ? this.#siblings.get(previous[0].id) : undefined;
    const planned = schema.fields.map((field) => {
      const storageName = this.#storageName(field);
      const candidate = previousByName.get(storageName);
      const previousField = candidate && keepsId(candidate.type, field.type) ? candidate : undefined;
      this.replaced ||= !previousField && Boolean(siblings?.has(storageName.toLowerCase()));
      return this.#field(field, storageName, previousField, parent + field.name);
    });
    return { fields: planned.map(({ field }) => field), mapping: planned.map(({ mapping }) => mapping) };
  }

  /** Keeps known IDs first, then follows Delta's order: struct fields before list and map entries. */
  assignIds(largestDeltaId: number, reserved: ReadonlySet<number>): void {
    const pending = [...this.#fields, ...this.#elements];
    const used = new Set<number>();
    for (const { previous, path } of pending) {
      if (previous !== undefined && used.has(previous)) {
        throw new XTableError('CORRUPT_DATA', `Field ID ${previous} appears twice, at ${path}`);
      }
      if (previous !== undefined) {
        used.add(previous);
      }
    }
    const preferred = pending.map((item) => item.preferred ?? 0);
    let next = Math.max(this.#lastColumnId, largestDeltaId, ...preferred);
    const allocate = () => {
      do {
        next++;
      } while (reserved.has(next));
      return next;
    };
    for (const item of pending) {
      item.assign(item.previous ?? this.#newId(item, used, reserved, allocate));
    }
  }

  #newId(
    { preferred }: PendingId,
    used: Set<number>,
    reserved: ReadonlySet<number>,
    allocate: () => number,
  ): number {
    // An Iceberg table never assigns an ID again, not even after its column was dropped.
    const id =
      preferred !== undefined &&
      preferred > this.#lastColumnId &&
      !used.has(preferred) &&
      !reserved.has(preferred)
        ? preferred
        : allocate();
    used.add(id);
    return id;
  }

  #storageName(field: DeltaField): string {
    const physicalName = field.metadata['delta.columnMapping.physicalName'];
    return this.#mode !== 'none' && typeof physicalName === 'string' ? physicalName : field.name;
  }

  #field(
    source: DeltaField,
    storageName: string,
    previous: IcebergField | undefined,
    path: string,
  ): { field: Field; mapping: MutableMapping } {
    const field: Field = { id: 0, name: source.name, required: false, type: 'string' };
    const mapping: MutableMapping = { 'field-id': 0, names: [storageName] };
    const deltaId = this.#mode === 'none' ? undefined : source.metadata['delta.columnMapping.id'];
    const preferred = typeof deltaId === 'number' ? deltaId : undefined;
    this.#fields.push({
      preferred,
      previous: previous?.id,
      path,
      assign: (id) => {
        this.renumbered ||= preferred !== undefined && id !== preferred;
        if (this.#mode === 'id' && id !== preferred) {
          throw new XTableError(
            'TARGET_MISMATCH',
            `Column '${path}' has field ID ${preferred ?? 'none'} in Delta and ${id} in the Iceberg ` +
              'table. Sync with the rebuild option to build the Iceberg table again',
          );
        }
        field.id = id;
        mapping['field-id'] = id;
      },
    });
    const nestedIds = source.metadata['delta.columnMapping.nested.ids'];
    const planned = this.#type(source.type, previous?.type, path, {
      ids: this.#mode !== 'none' && isRecord(nestedIds) ? nestedIds : {},
      key: storageName,
    });
    field.type = planned.type;
    if (planned.mapping.length > 0) {
      mapping.fields = planned.mapping;
    }
    const { comment } = source.metadata;
    if (typeof comment === 'string' && comment !== '') {
      field.doc = comment;
    }
    return { field, mapping };
  }

  #type(
    type: DeltaType,
    previous: IcebergFieldType | undefined,
    path: string,
    nested: NestedIds,
  ): PlannedType {
    if (typeof type === 'string') {
      return { type: primitiveType(type, path, this.#formatVersion), mapping: [] };
    }
    if (type.type === 'struct') {
      const { fields, mapping } = this.struct(type, structFields(previous), `${path}.`);
      return { type: { type: 'struct', fields }, mapping };
    }
    return type.type === 'array'
      ? this.#list(type, previous, path, nested)
      : this.#map(type, previous, path, nested);
  }

  #list(
    type: DeltaArray,
    previous: IcebergFieldType | undefined,
    path: string,
    nested: NestedIds,
  ): PlannedType {
    const before = isType(previous, 'list') ? previous : undefined;
    const list: IcebergType = { type: 'list', 'element-id': 0, element: 'string', 'element-required': false };
    const element = this.#entry('element', before?.['element-id'], path, nested, (id) => {
      list['element-id'] = id;
    });
    const planned = this.#type(type.elementType, before?.element, `${path}.element`, element.nested);
    list.element = planned.type;
    return { type: list, mapping: [withFields(element.mapping, planned.mapping)] };
  }

  #map(type: DeltaMap, previous: IcebergFieldType | undefined, path: string, nested: NestedIds): PlannedType {
    const before = isType(previous, 'map') ? previous : undefined;
    const map: IcebergType = {
      type: 'map',
      'key-id': 0,
      key: 'string',
      'value-id': 0,
      value: 'string',
      'value-required': false,
    };
    const key = this.#entry('key', before?.['key-id'], path, nested, (id) => {
      map['key-id'] = id;
    });
    const value = this.#entry('value', before?.['value-id'], path, nested, (id) => {
      map['value-id'] = id;
    });
    const plannedKey = this.#type(type.keyType, before?.key, `${path}.key`, key.nested);
    const plannedValue = this.#type(type.valueType, before?.value, `${path}.value`, value.nested);
    map.key = plannedKey.type;
    map.value = plannedValue.type;
    return {
      type: map,
      mapping: [withFields(key.mapping, plannedKey.mapping), withFields(value.mapping, plannedValue.mapping)],
    };
  }

  #entry(
    name: 'element' | 'key' | 'value',
    previous: number | undefined,
    path: string,
    { ids, key }: NestedIds,
    assign: (id: number) => void,
  ): { mapping: MutableMapping; nested: NestedIds } {
    const mapping: MutableMapping = { 'field-id': 0, names: [name] };
    const nested = { ids, key: `${key}.${name}` };
    const preferred = ids[nested.key];
    this.#elements.push({
      preferred: typeof preferred === 'number' ? preferred : undefined,
      previous,
      path: `${path}.${name}`,
      assign: (id) => {
        assign(id);
        mapping['field-id'] = id;
      },
    });
    return { mapping, nested };
  }
}

/** Field IDs that Delta stores for the entries of lists and maps below one column. */
interface NestedIds {
  readonly ids: Readonly<Record<string, unknown>>;
  readonly key: string;
}

function withFields(mapping: MutableMapping, fields: MutableMapping[]): MutableMapping {
  if (fields.length > 0) {
    mapping.fields = fields;
  }
  return mapping;
}

function structFields(type: IcebergFieldType | undefined): readonly IcebergField[] | undefined {
  return isType(type, 'struct') ? type.fields : undefined;
}

function isType<Kind extends 'struct' | 'list' | 'map'>(
  type: IcebergFieldType | undefined,
  kind: Kind,
): type is Extract<IcebergFieldType, { readonly type: Kind }> {
  return typeof type === 'object' && type.type === kind;
}

const primitives: Readonly<Record<string, Primitive>> = {
  string: 'string',
  boolean: 'boolean',
  byte: 'int',
  short: 'int',
  integer: 'int',
  long: 'long',
  float: 'float',
  double: 'double',
  binary: 'binary',
  date: 'date',
  timestamp: 'timestamptz',
  timestamp_ntz: 'timestamp',
};

function primitiveType(type: string, path: string, formatVersion: number): Primitive {
  const primitive = Object.hasOwn(primitives, type) ? primitives[type] : undefined;
  if (primitive) {
    return primitive;
  }
  const decimal = decimalType(type);
  if (decimal && decimal.scale >= 0) {
    return `decimal(${decimal.precision}, ${decimal.scale})`;
  }
  if (type === 'variant' && formatVersion >= 3) {
    return type;
  }
  const hint = type === 'variant' ? ', which needs Iceberg format version 3' : '';
  throw new XTableError('UNSUPPORTED_FEATURE', `Column '${path}' has type ${type}${hint}`);
}

/** Tells whether a column can keep its field ID under Iceberg's type promotion rules. */
function keepsId(before: IcebergFieldType, type: DeltaType): boolean {
  if (typeof type === 'string') {
    return typeof before === 'string' && promotes(before, primitives[type] ?? type);
  }
  if (type.type === 'struct') {
    return isType(before, 'struct');
  }
  if (type.type === 'array') {
    return isType(before, 'list') && keepsId(before.element, type.elementType);
  }
  return isType(before, 'map') && keepsId(before.key, type.keyType) && keepsId(before.value, type.valueType);
}

function promotes(before: string, after: string): boolean {
  const [from, to] = [decimalType(before), decimalType(after)];
  if (from && to) {
    return from.scale === to.scale && from.precision <= to.precision;
  }
  return (
    before === after || (before === 'int' && after === 'long') || (before === 'float' && after === 'double')
  );
}

export function sameFields(left: readonly IcebergField[], right: readonly IcebergField[]): boolean {
  return fieldsKey(left) === fieldsKey(right);
}

function fieldsKey(fields: readonly IcebergField[]): string {
  return JSON.stringify(
    fields.map(({ id, name, required, type, doc }) => [id, name, required, typeKey(type), doc]),
  );
}

function typeKey(type: IcebergFieldType): unknown {
  if (typeof type === 'string') {
    return type.replaceAll(' ', '');
  }
  if (isType(type, 'struct')) {
    return ['struct', fieldsKey(type.fields)];
  }
  if (isType(type, 'list')) {
    return ['list', type['element-id'], type['element-required'], typeKey(type.element)];
  }
  if (isType(type, 'map')) {
    return [
      'map',
      type['key-id'],
      typeKey(type.key),
      type['value-id'],
      type['value-required'],
      typeKey(type.value),
    ];
  }
  return JSON.stringify(type);
}
