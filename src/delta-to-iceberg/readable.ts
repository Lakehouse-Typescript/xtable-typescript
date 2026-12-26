import type { IcebergField } from '../iceberg-schema.js';
import type { ParquetFooter, ParquetNode } from '../parquet/footer.js';
import { ColumnCheck } from '../parquet/readable.js';
import type { SchemaPlan } from './schema.js';

/** Checks that a file reads the same through Delta column rules and Iceberg field IDs. */
export function checkReadable(
  footer: ParquetFooter,
  path: string,
  schema: Pick<SchemaPlan, 'fields' | 'storageNames' | 'match'>,
): ColumnCheck {
  const check = new DeltaColumnCheck(footer, path, schema);
  check.struct(schema.fields, footer.columns, []);
  return check;
}

class DeltaColumnCheck extends ColumnCheck {
  constructor(
    footer: ParquetFooter,
    path: string,
    readonly schema: Pick<SchemaPlan, 'storageNames' | 'match'>,
  ) {
    super(footer, path);
  }

  protected override find(
    field: IcebergField,
    nodes: readonly ParquetNode[],
    path: readonly string[],
  ): ParquetNode | undefined {
    const name = this.schema.storageNames.get(field.id) ?? field.name;
    const named = nodes.find((node) => node.name === name);
    if (!this.footer.hasIds) {
      return named ?? this.#missing(name, nodes, path);
    }
    const identified = nodes.find((node) => node.id === field.id);
    // With names, a file with field IDs must agree on both, because Iceberg reads by ID.
    if (this.schema.match === 'name' && identified !== named) {
      const found = named ?? identified;
      throw this.problem(
        path,
        `the file has column '${found?.name}' with field ID ${found?.id ?? 'none'}, expected ` +
          `'${name}' with field ID ${field.id}`,
      );
    }
    return identified;
  }

  #missing(name: string, nodes: readonly ParquetNode[], path: readonly string[]): undefined {
    const similar = nodes.find((node) => node.name.toLowerCase() === name.toLowerCase());
    if (similar) {
      throw this.problem(path, `the file spells the column '${similar.name}'`);
    }
  }
}
