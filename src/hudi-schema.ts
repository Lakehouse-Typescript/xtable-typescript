import type { HudiStruct, HudiTable, HudiType } from 'hudi-typescript';
import type { Field, IcebergType, Primitive } from 'iceberg-typescript/metadata';
import type { IcebergTable } from 'iceberg-typescript/table';
import type { IcebergField, IcebergFieldType } from './iceberg-schema.js';
import type { NameMapping } from './name-mapping.js';
import { XTableError } from './errors.js';

export interface HudiSchemaPlan {
  readonly fields: Field[];
  readonly mapping: NameMapping;
  /** Partition values and non-null defaults must be present even in older files. */
  readonly stored: ReadonlySet<number>;
}

function primitive(type: HudiType): Primitive {
  switch (type) {
    case 'boolean':
    case 'int':
    case 'long':
    case 'float':
    case 'double':
    case 'string':
    case 'binary':
    case 'date':
      return type;
    case 'timestamp':
    case 'timestamp_millis':
      return 'timestamptz';
    case 'timestamp_ntz':
    case 'timestamp_ntz_millis':
      return 'timestamp';
    default:
      if (typeof type !== 'string' && type.type === 'decimal' && type.precision <= 38) {
        return `decimal(${type.precision}, ${type.scale})`;
      }
      throw new XTableError(
        'UNSUPPORTED_FEATURE',
        `Unsupported Hudi column type: ${typeof type === 'string' ? type : type.type}`,
      );
  }
}

function incompatible(path: string): never {
  throw new XTableError(
    'UNSUPPORTED_FEATURE',
    `An existing mirror accepts nullable Hudi additions. Choose a new mirror for the change to '${path}'.`,
  );
}

function checkedPrimitive(source: HudiType, previous: IcebergFieldType | undefined, path: string): Primitive {
  const type = primitive(source);
  if (
    previous &&
    (typeof previous !== 'string' || previous.replaceAll(' ', '') !== type.replaceAll(' ', ''))
  ) {
    incompatible(path);
  }
  return type;
}

function previousMap(previous: IcebergFieldType | undefined, valueNullable: boolean, path: string) {
  if (
    previous &&
    (typeof previous === 'string' ||
      previous.type !== 'map' ||
      previous.key !== 'string' ||
      previous['value-required'] === valueNullable)
  ) {
    incompatible(path);
  }
  return previous;
}

/** Match names within each parent. A new field can occur between two existing siblings. */
export function planHudiSchema(table: HudiTable, mirror?: IcebergTable): HudiSchemaPlan {
  let lastId = mirror?.metadata['last-column-id'] ?? 0;
  const stored = new Set<number>();

  function struct(
    source: HudiStruct,
    previous: readonly IcebergField[] | undefined,
    parent: string,
  ): Field[] {
    const byName = new Map(previous?.map((field) => [field.name, field]));
    let retained = 0;
    // Allocate siblings before descending, following Iceberg's fresh ID order.
    const siblings = source.fields.map((field) => {
      const before = byName.get(field.name);
      if (before) {
        if (previous?.[retained++] !== before || before.required === field.nullable) {
          incompatible(parent + field.name);
        }
      } else if (previous && !field.nullable) {
        incompatible(parent + field.name);
      }
      const id = before?.id ?? ++lastId;
      if (field.default != null || (!parent && table.partitionBy.includes(field.name))) {
        stored.add(id);
      }
      return { field, before, id };
    });
    const missing = previous?.[retained];
    if (missing) {
      incompatible(parent + missing.name);
    }
    return siblings.map(({ field, before, id }) => ({
      id,
      name: field.name,
      required: !field.nullable,
      type: convert(field.type, before?.type, parent + field.name),
    }));
  }

  function convert(source: HudiType, previous: IcebergFieldType | undefined, path: string): IcebergType {
    if (typeof source !== 'string' && source.type === 'struct') {
      if (previous && (typeof previous === 'string' || previous.type !== 'struct')) {
        incompatible(path);
      }
      return { type: 'struct', fields: struct(source, previous?.fields, path + '.') };
    }
    if (typeof source !== 'string' && source.type === 'array') {
      if (
        previous &&
        (typeof previous === 'string' ||
          previous.type !== 'list' ||
          previous['element-required'] === source.elementNullable)
      ) {
        incompatible(path);
      }
      return {
        type: 'list',
        'element-id': previous?.['element-id'] ?? ++lastId,
        'element-required': !source.elementNullable,
        element: convert(source.element, previous?.element, path + '.element'),
      };
    }
    if (typeof source !== 'string' && source.type === 'map') {
      const before = previousMap(previous, source.valueNullable, path);
      return {
        type: 'map',
        'key-id': before?.['key-id'] ?? ++lastId,
        key: 'string',
        'value-id': before?.['value-id'] ?? ++lastId,
        'value-required': !source.valueNullable,
        value: convert(source.value, before?.value, path + '.value'),
      };
    }
    return checkedPrimitive(source, previous, path);
  }

  const fields = struct(table.schema, mirror?.schema.fields, '');
  return { fields, mapping: mappingFor({ type: 'struct', fields }), stored };
}

// Iceberg assigns IDs to collection entries, including the implicit string key of a Hudi map.
function mappingFor(type: IcebergType): NameMapping {
  if (typeof type === 'string') {
    return [];
  }
  const entry = (id: number, name: string, value: IcebergType) => {
    const fields = mappingFor(value);
    return { 'field-id': id, names: [name], ...(fields.length > 0 && { fields }) };
  };
  switch (type.type) {
    case 'struct':
      return type.fields.map(({ id, name, type }) => entry(id, name, type));
    case 'list':
      return [entry(type['element-id'], 'element', type.element)];
    case 'map':
      return [entry(type['key-id'], 'key', type.key), entry(type['value-id'], 'value', type.value)];
  }
}
