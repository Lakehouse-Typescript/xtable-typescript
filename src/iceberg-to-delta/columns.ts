import type { IcebergField } from '../iceberg-schema.js';
import { XTableError } from '../errors.js';
import type { NameMapping } from '../name-mapping.js';
import { ColumnIndex } from '../parquet/column-index.js';
import type { ParquetFooter, ParquetNode } from '../parquet/footer.js';
import { ColumnCheck } from '../parquet/readable.js';

/** Where one data file stores the columns of the table. */
export interface FileColumns {
  readonly path: string;
  readonly hasIds: boolean;
  readonly int96: boolean;
  /** Stored name of each field that the file has, by field ID. */
  readonly names: ReadonlyMap<number, string>;
  /** Names next to each field that the file lacks, in lower case. */
  readonly siblings: ReadonlyMap<number, ReadonlySet<string>>;
}

export interface ColumnSource {
  readonly path: string;
  readonly footer: ParquetFooter;
  readonly mapping: NameMapping;
  /** Identity partition values of the file by source field ID. */
  readonly partition: ReadonlyMap<number, unknown>;
  /** Fields that Delta reads from its log instead of the file. */
  readonly partitionIds: ReadonlySet<number>;
}

/** Finds the columns of a file in the way that Iceberg does and checks that Delta can read them. */
export function locateColumns(source: ColumnSource, fields: readonly IcebergField[]): FileColumns {
  const { path, footer, mapping } = source;
  if (!footer.hasIds && mapping.length === 0) {
    throw new XTableError(
      'UNREADABLE_FILE',
      `${path} has no field IDs, and the table has no name mapping to find its columns`,
    );
  }
  const check = new IcebergColumnCheck(source);
  check.struct(fields, new ColumnIndex(footer.columns), []);
  const { int96, names, siblings } = check;
  return { path, hasIds: footer.hasIds, int96, names, siblings };
}

class IcebergColumnCheck extends ColumnCheck {
  readonly names = new Map<number, string>();
  readonly siblings = new Map<number, ReadonlySet<string>>();
  readonly #mapped: ReadonlyMap<number, readonly string[]> | undefined;

  constructor(readonly source: ColumnSource) {
    super(source.footer, source.path);
    this.#mapped = source.footer.hasIds ? undefined : allNames(source.mapping);
  }

  protected override find(
    field: IcebergField,
    columns: ColumnIndex,
    path: readonly string[],
  ): ParquetNode | undefined {
    const node = this.#mapped ? columns.firstOf(this.#mapped.get(field.id) ?? []) : columns.byId(field.id);
    if (node) {
      this.names.set(field.id, node.name);
    } else {
      this.#missing(field, path);
      this.siblings.set(field.id, columns.lowerNames);
    }
    return node;
  }

  /** Delta reads a column that the file lacks as null, so Iceberg must do the same. */
  #missing(field: IcebergField, path: readonly string[]): void {
    const { partition, partitionIds } = this.source;
    if (partitionIds.has(field.id)) {
      return;
    }
    if ((partition.get(field.id) ?? null) !== null) {
      throw this.problem(path, 'the file leaves out a partition value');
    }
    if ((field['initial-default'] ?? null) !== null) {
      throw this.problem(path, 'the file was written before the column got its default value');
    }
    if (field.required) {
      throw this.problem(path, 'the file lacks a required column');
    }
  }
}

function allNames(mapping: NameMapping, names = new Map<number, readonly string[]>()): typeof names {
  for (const field of mapping) {
    if (field['field-id'] !== undefined) {
      names.set(field['field-id'], field.names);
    }
    allNames(field.fields ?? [], names);
  }
  return names;
}
