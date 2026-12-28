import type { IcebergField } from '../iceberg-schema.js';
import { ColumnIndex } from '../parquet/column-index.js';
import type { ParquetFooter, ParquetNode } from '../parquet/footer.js';
import { ColumnCheck } from '../parquet/readable.js';
import type { SchemaPlan } from './schema.js';

/** Checks that a file reads the same through Delta column rules and Iceberg field IDs. */
export function checkReadable(
  footer: ParquetFooter,
  path: string,
  schema: Pick<SchemaPlan, 'fields' | 'storageNames' | 'match'>,
  columns = new ColumnIndex(footer.columns),
  stored?: ReadonlySet<number>,
): ColumnCheck {
  const check = new DeltaColumnCheck(footer, path, schema, stored);
  check.struct(schema.fields, columns, []);
  return check;
}

class DeltaColumnCheck extends ColumnCheck {
  constructor(
    footer: ParquetFooter,
    path: string,
    readonly schema: Pick<SchemaPlan, 'storageNames' | 'match'>,
    stored?: ReadonlySet<number>,
  ) {
    super(footer, path, stored);
  }

  protected override find(
    field: IcebergField,
    columns: ColumnIndex,
    path: readonly string[],
  ): ParquetNode | undefined {
    if (this.footer.hasIds && this.schema.match === 'id') {
      return columns.byId(field.id);
    }
    const name = this.schema.storageNames.get(field.id) ?? field.name;
    const named = columns.byName(name);
    if (!this.footer.hasIds) {
      return named ?? this.#missing(name, columns, path);
    }
    const identified = columns.byId(field.id);
    // With names, a file with field IDs must agree on both, because Iceberg reads by ID.
    if (identified !== named) {
      const found = named ?? identified;
      throw this.problem(
        path,
        `the file has column '${found?.name}' with field ID ${found?.id ?? 'none'}, expected ` +
          `'${name}' with field ID ${field.id}`,
      );
    }
    return identified;
  }

  #missing(name: string, columns: ColumnIndex, path: readonly string[]): undefined {
    const lower = name.toLowerCase();
    if (!columns.lowerNames.has(lower)) {
      return;
    }
    const similar = columns.nodes.find((node) => node.name.toLowerCase() === lower);
    if (similar) {
      throw this.problem(path, `the file spells the column '${similar.name}'`);
    }
  }
}
