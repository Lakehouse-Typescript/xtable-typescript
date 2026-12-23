import type { Field, IcebergType, ListType, MapType } from 'iceberg-typescript/metadata';
import { XTableError } from '../errors.js';
import { decimalType } from '../values.js';
import type { ParquetFooter, ParquetNode } from './footer.js';

export interface ReadableOptions {
  readonly path: string;
  /** Name that data files use for each column, by field ID. */
  readonly names: ReadonlyMap<number, string>;
  /**
   * How the source table finds a column in a file. With `name`, a file that has field IDs must
   * agree on both, because one format reads by name and the other by ID.
   */
  readonly match: 'name' | 'id';
}

export interface ReadableResult {
  /** The file stores timestamps in the INT96 layout. */
  readonly int96: boolean;
  /** Double columns that the file stores as 32-bit floats. */
  readonly floatIds: ReadonlySet<number>;
}

/** Checks that a file reads the same through Delta column rules and Iceberg field IDs. */
export function checkReadable(
  footer: ParquetFooter,
  fields: readonly Field[],
  options: ReadableOptions,
): ReadableResult {
  const check = new Check(footer.hasIds, options);
  check.struct(fields, footer.columns, []);
  return { int96: check.int96, floatIds: check.floatIds };
}

class Check {
  int96 = false;
  readonly floatIds = new Set<number>();

  constructor(
    readonly hasIds: boolean,
    readonly options: ReadableOptions,
  ) {}

  struct(fields: readonly Field[], nodes: readonly ParquetNode[], parent: readonly string[]): void {
    const byName = new Map(nodes.map((node) => [node.name, node]));
    const byId = new Map(nodes.flatMap((node) => (node.id === undefined ? [] : [[node.id, node] as const])));
    for (const field of fields) {
      const path = [...parent, field.name];
      const name = this.options.names.get(field.id) ?? field.name;
      const node = this.#find(name, field.id, byName, byId, path);
      if (node) {
        this.#column(field.type, node, path);
        if (field.type === 'double' && node.type === 'FLOAT') {
          this.floatIds.add(field.id);
        }
      } else {
        this.#missing(name, nodes, path);
      }
    }
  }

  #find(
    name: string,
    id: number,
    byName: ReadonlyMap<string, ParquetNode>,
    byId: ReadonlyMap<number, ParquetNode>,
    path: readonly string[],
  ): ParquetNode | undefined {
    const named = byName.get(name);
    if (!this.hasIds) {
      return named;
    }
    const identified = byId.get(id);
    if (identified !== named && (this.options.match === 'name' || !identified)) {
      const found = named ?? identified;
      throw this.#problem(
        path,
        `the file has column '${found?.name}' with field ID ${found?.id ?? 'none'}, expected ` +
          `'${name}' with field ID ${id}`,
      );
    }
    return identified;
  }

  #missing(name: string, nodes: readonly ParquetNode[], path: readonly string[]): void {
    const similar = this.hasIds
      ? undefined
      : nodes.find((node) => node.name.toLowerCase() === name.toLowerCase());
    if (similar) {
      throw this.#problem(path, `the file spells the column '${similar.name}'`);
    }
  }

  #column(type: IcebergType, node: ParquetNode, path: readonly string[]): void {
    if (node.repetition === 'repeated') {
      throw this.#problem(path, 'the file stores a repeated value without a list');
    }
    this.#value(type, node, path);
  }

  #value(type: IcebergType, node: ParquetNode, path: readonly string[]): void {
    if (typeof type === 'string') {
      this.#primitive(type, node, path);
      return;
    }
    switch (type.type) {
      case 'struct':
        if (node.type !== undefined || node.annotation) {
          throw this.#problem(path, `the file stores ${describe(node)}, expected a struct`);
        }
        this.struct(type.fields, node.children, path);
        return;
      case 'list':
        this.#list(type, node, path);
        return;
      case 'map':
        this.#map(type, node, path);
        return;
      default:
        throw this.#problem(path, `type ${JSON.stringify(type)} is not supported`);
    }
  }

  #list(type: ListType, node: ParquetNode, path: readonly string[]): void {
    const [repeated, ...rest] = node.children;
    if (node.annotation?.kind !== 'list' || repeated?.repetition !== 'repeated' || rest.length > 0) {
      throw this.#problem(path, `the file stores ${describe(node)}, expected a list`);
    }
    const element = listElement(node, repeated);
    this.#nested(type['element-id'], element, [...path, 'element']);
    this.#value(type.element, element, [...path, 'element']);
  }

  #map(type: MapType, node: ParquetNode, path: readonly string[]): void {
    const [entries] = node.children;
    const [key, value] = entries?.children ?? [];
    if (node.annotation?.kind !== 'map' || entries?.repetition !== 'repeated' || !key || !value) {
      throw this.#problem(path, `the file stores ${describe(node)}, expected a map`);
    }
    this.#nested(type['key-id'], key, [...path, 'key']);
    this.#nested(type['value-id'], value, [...path, 'value']);
    this.#value(type.key, key, [...path, 'key']);
    this.#value(type.value, value, [...path, 'value']);
  }

  /** Iceberg readers drop a list or map whose entries have no ID in a file that has IDs. */
  #nested(id: number, node: ParquetNode, path: readonly string[]): void {
    if (this.hasIds && node.id !== id) {
      throw this.#problem(path, `the file has field ID ${node.id ?? 'none'}, expected ${id}`);
    }
  }

  #primitive(type: string, node: ParquetNode, path: readonly string[]): void {
    if (!readsAs(type, node)) {
      throw this.#problem(path, `the file stores ${describe(node)}, expected ${type}`);
    }
    if (node.type === 'INT96') {
      this.int96 = true;
    }
  }

  #problem(path: readonly string[], detail: string): XTableError {
    return new XTableError(
      'UNREADABLE_FILE',
      `Column '${path.join('.')}' cannot be read in both formats from ${this.options.path}: ${detail}`,
    );
  }
}

function listElement(list: ParquetNode, repeated: ParquetNode): ParquetNode {
  const [only, ...others] = repeated.children;
  // Older writers use a two-level layout, where the repeated node is the element itself.
  const twoLevel =
    !only || others.length > 0 || repeated.name === 'array' || repeated.name === `${list.name}_tuple`;
  return twoLevel ? repeated : only;
}

function describe(node: ParquetNode): string {
  const kind = node.annotation?.kind;
  const type = node.type ?? 'a group';
  return kind === undefined ? type : `${type} (${kind})`;
}

const textKinds = new Set(['string', 'enum', 'json']);

function readsAs(type: string, node: ParquetNode): boolean {
  const annotation = node.annotation;
  switch (type) {
    case 'boolean':
      return node.type === 'BOOLEAN';
    case 'int':
      return isInteger(node, 'INT32');
    case 'long':
      return isInteger(node, 'INT32') || isInteger(node, 'INT64');
    case 'float':
      return node.type === 'FLOAT';
    case 'double':
      return node.type === 'FLOAT' || node.type === 'DOUBLE';
    case 'date':
      return node.type === 'INT32' && (!annotation || annotation.kind === 'date');
    case 'string':
      return node.type === 'BYTE_ARRAY' && (!annotation || textKinds.has(annotation.kind));
    case 'binary':
      return node.type === 'BYTE_ARRAY' && annotation?.kind !== 'decimal';
    case 'timestamp':
    case 'timestamptz':
      return (
        (node.type === 'INT96' && type === 'timestamptz') ||
        (node.type === 'INT64' && annotation?.kind === 'timestamp' && annotation.unit !== 'nanos')
      );
    case 'uuid':
      return node.type === 'FIXED_LEN_BYTE_ARRAY' && node.length === 16;
    case 'variant':
      return ['metadata', 'value'].every((name) =>
        node.children.some((child) => child.name === name && child.type === 'BYTE_ARRAY'),
      );
    default:
      return readsAsParameterized(type, node);
  }
}

function isInteger({ type, annotation }: ParquetNode, stored: 'INT32' | 'INT64'): boolean {
  if (type !== stored) {
    return false;
  }
  return !annotation || (annotation.kind === 'integer' && (annotation.signed || annotation.bits < 32));
}

function readsAsParameterized(type: string, { type: stored, length, annotation }: ParquetNode): boolean {
  const fixed = /^fixed\[(\d+)\]$/.exec(type);
  if (fixed) {
    return stored === 'FIXED_LEN_BYTE_ARRAY' && length === Number(fixed[1]);
  }
  const decimal = decimalType(type);
  return (
    decimal !== undefined &&
    annotation?.kind === 'decimal' &&
    annotation.scale === decimal.scale &&
    annotation.precision <= decimal.precision &&
    (stored === 'INT32' || stored === 'INT64' || stored === 'BYTE_ARRAY' || stored === 'FIXED_LEN_BYTE_ARRAY')
  );
}
