import type { ParquetNode } from './footer.js';

// For small structs scanning is cheaper than allocating a map.
const scanLimit = 16;

/** Lookups are local to one struct. Build only the indexes its reader needs. */
export class ColumnIndex {
  #positions?: Map<string, number>;
  #ids?: Map<number, ParquetNode>;
  #lowerNames?: Set<string>;

  constructor(readonly nodes: readonly ParquetNode[]) {}

  byId(id: number): ParquetNode | undefined {
    if (this.nodes.length <= scanLimit) {
      return this.nodes.find((node) => node.id === id);
    }
    if (!this.#ids) {
      this.#ids = new Map();
      for (const node of this.nodes) {
        if (node.id !== undefined && !this.#ids.has(node.id)) {
          this.#ids.set(node.id, node);
        }
      }
    }
    return this.#ids.get(id);
  }

  #position(name: string): number {
    if (!this.#positions) {
      this.#positions = new Map();
      for (const [index, node] of this.nodes.entries()) {
        if (!this.#positions.has(node.name)) {
          this.#positions.set(node.name, index);
        }
      }
    }
    return this.#positions.get(name) ?? this.nodes.length;
  }

  byName(name: string): ParquetNode | undefined {
    if (this.nodes.length <= scanLimit) {
      return this.nodes.find((node) => node.name === name);
    }
    return this.nodes[this.#position(name)];
  }

  /** A name mapping can list aliases in a different order from the file. */
  firstOf(names: readonly string[]): ParquetNode | undefined {
    if (this.nodes.length <= scanLimit) {
      return this.nodes.find((node) => names.includes(node.name));
    }
    let first = this.nodes.length;
    for (const name of names) {
      first = Math.min(first, this.#position(name));
    }
    return this.nodes[first];
  }

  get lowerNames(): ReadonlySet<string> {
    return (this.#lowerNames ??= new Set(this.nodes.map(({ name }) => name.toLowerCase())));
  }
}
