import type { DeepReadonly } from 'iceberg-typescript';
import type { Field, IcebergType } from 'iceberg-typescript/metadata';

export type IcebergField = DeepReadonly<Field>;
export type IcebergFieldType = DeepReadonly<IcebergType>;

/** Fields of the structs inside of a type. */
export function nestedFields(type: IcebergFieldType): (readonly IcebergField[])[] {
  if (typeof type === 'string') {
    return [];
  }
  switch (type.type) {
    case 'struct':
      return [type.fields];
    case 'list':
      return nestedFields(type.element);
    case 'map':
      return [...nestedFields(type.key), ...nestedFields(type.value)];
    default:
      return [];
  }
}

/** Struct fields at every level, without the entries of lists and maps. */
export function allFields(fields: readonly IcebergField[]): IcebergField[] {
  return fields.flatMap((field) => [field, ...nestedFields(field.type).flatMap(allFields)]);
}
