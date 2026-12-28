import type { IcebergField, IcebergFieldType } from '../iceberg-schema.js';
import { XTableError } from '../errors.js';
import { decimalType } from '../values.js';
import { ColumnIndex } from './column-index.js';
import type { ParquetFooter, ParquetNode } from './footer.js';

/** Walks the columns of a file next to the table schema and checks that every type is readable. */
export abstract class ColumnCheck {
  /** The file stores timestamps in the INT96 layout. */
  int96 = false;
  /** Double columns that the file stores as 32-bit floats. */
  readonly floatIds = new Set<number>();

  constructor(
    readonly footer: ParquetFooter,
    readonly path: string,
    /** Self-contained files also have to respect required fields and store these additional IDs. */
    private readonly stored?: ReadonlySet<number>,
  ) {}

  /** Finds the column of a field among the columns of its parent. */
  protected abstract find(
    field: IcebergField,
    columns: ColumnIndex,
    path: readonly string[],
  ): ParquetNode | undefined;

  struct(fields: readonly IcebergField[], columns: ColumnIndex, parent: readonly string[]): void {
    for (const field of fields) {
      const path = [...parent, field.name];
      const node = this.find(field, columns, path);
      if (this.stored && (field.required || this.stored.has(field.id)) && !node) {
        throw this.problem(path, 'the file must include this column');
      }
      if (this.stored && field.required && node?.repetition === 'optional') {
        throw this.problem(path, 'the file allows nulls in a required field');
      }
      if (node) {
        this.#column(field.type, node, path);
        if (field.type === 'double' && node.type === 'FLOAT') {
          this.floatIds.add(field.id);
        }
      }
    }
  }

  protected problem(path: readonly string[], detail: string): XTableError {
    return new XTableError(
      'UNREADABLE_FILE',
      `Column '${path.join('.')}' cannot be read in both formats from ${this.path}: ${detail}`,
    );
  }

  #column(type: IcebergFieldType, node: ParquetNode, path: readonly string[]): void {
    if (node.repetition === 'repeated') {
      throw this.problem(path, 'the file stores a repeated value without a list');
    }
    this.#value(type, node, path);
  }

  #value(type: IcebergFieldType, node: ParquetNode, path: readonly string[]): void {
    if (typeof type === 'string') {
      this.#primitive(type, node, path);
      return;
    }
    switch (type.type) {
      case 'struct':
        if (node.type !== undefined || node.annotation) {
          throw this.problem(path, `the file stores ${describe(node)}, expected a struct`);
        }
        this.struct(type.fields, new ColumnIndex(node.children), path);
        return;
      case 'list':
        this.#list(type, node, path);
        return;
      case 'map':
        this.#map(type, node, path);
        return;
      default:
        throw this.problem(path, `type ${JSON.stringify(type)} is not supported`);
    }
  }

  #list(
    type: Extract<IcebergFieldType, { readonly type: 'list' }>,
    node: ParquetNode,
    path: readonly string[],
  ): void {
    const [repeated, ...rest] = node.children;
    if (node.annotation?.kind !== 'list' || repeated?.repetition !== 'repeated' || rest.length > 0) {
      throw this.problem(path, `the file stores ${describe(node)}, expected a list`);
    }
    const element = listElement(node, repeated);
    this.#nested(type['element-id'], type['element-required'], element, [...path, 'element']);
    this.#value(type.element, element, [...path, 'element']);
  }

  #map(
    type: Extract<IcebergFieldType, { readonly type: 'map' }>,
    node: ParquetNode,
    path: readonly string[],
  ): void {
    const [entries] = node.children;
    const [key, value] = entries?.children ?? [];
    if (node.annotation?.kind !== 'map' || entries?.repetition !== 'repeated' || !key || !value) {
      throw this.problem(path, `the file stores ${describe(node)}, expected a map`);
    }
    this.#nested(type['key-id'], true, key, [...path, 'key']);
    this.#nested(type['value-id'], type['value-required'], value, [...path, 'value']);
    this.#value(type.key, key, [...path, 'key']);
    this.#value(type.value, value, [...path, 'value']);
  }

  /** Iceberg readers drop a list or map whose entries have no ID in a file that has IDs. */
  #nested(id: number, required: boolean, node: ParquetNode, path: readonly string[]): void {
    if (this.stored && required && node.repetition === 'optional') {
      throw this.problem(path, 'the file allows nulls in a required entry');
    }
    if (this.footer.hasIds && node.id !== id) {
      throw this.problem(path, `the file has field ID ${node.id ?? 'none'}, expected ${id}`);
    }
  }

  #primitive(type: string, node: ParquetNode, path: readonly string[]): void {
    if (!readsAs(type, node)) {
      throw this.problem(path, `the file stores ${describe(node)}, expected ${type}`);
    }
    if (node.type === 'INT96') {
      this.int96 = true;
    }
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

/** The stored types that readers of both formats turn into an Iceberg type. */
const primitiveChecks: ReadonlyMap<string, (node: ParquetNode) => boolean> = new Map([
  ['boolean', ({ type }) => type === 'BOOLEAN'],
  ['int', (node) => isInteger(node, 'INT32')],
  ['long', (node) => isInteger(node, 'INT32') || isInteger(node, 'INT64')],
  ['float', ({ type }) => type === 'FLOAT'],
  ['double', ({ type }) => type === 'FLOAT' || type === 'DOUBLE'],
  ['date', ({ type, annotation }) => type === 'INT32' && (!annotation || annotation.kind === 'date')],
  [
    'string',
    ({ type, annotation }) => type === 'BYTE_ARRAY' && (!annotation || textKinds.has(annotation.kind)),
  ],
  ['binary', ({ type, annotation }) => type === 'BYTE_ARRAY' && annotation?.kind !== 'decimal'],
  ['timestamp', isTimestamp],
  ['timestamptz', (node) => node.type === 'INT96' || isTimestamp(node)],
  ['uuid', ({ type, length }) => type === 'FIXED_LEN_BYTE_ARRAY' && length === 16],
  [
    'variant',
    ({ children }) =>
      ['metadata', 'value'].every((name) =>
        children.some((child) => child.name === name && child.type === 'BYTE_ARRAY'),
      ),
  ],
]);

function readsAs(type: string, node: ParquetNode): boolean {
  return primitiveChecks.get(type)?.(node) ?? readsAsParameterized(type, node);
}

function isTimestamp({ type, annotation }: ParquetNode): boolean {
  return type === 'INT64' && annotation?.kind === 'timestamp' && annotation.unit !== 'nanos';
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
