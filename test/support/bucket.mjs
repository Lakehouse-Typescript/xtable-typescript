/** An object store in memory, seen by Delta as keys below a root and by Iceberg as full URIs. */
export class Bucket {
  objects = new Map();

  io = {
    read: async (location) => this.#get(location),
    size: async (location) => BigInt(this.#get(location).length),
    readRange: async (location, offset, length) =>
      this.#get(location).subarray(Number(offset), Number(offset) + length),
    write: async (location, bytes) => {
      if (this.objects.has(location)) {
        throw Object.assign(new Error(`${location} exists`), { code: 'EEXIST' });
      }
      this.objects.set(location, Buffer.from(bytes));
    },
    delete: async (location) => {
      this.objects.delete(location);
    },
  };

  #get(location) {
    const bytes = this.objects.get(location);
    if (!bytes) {
      throw Object.assign(new Error(`${location} is missing`), { code: 'ENOENT' });
    }
    return bytes;
  }

  delta(root) {
    const uri = (key) => `${root}/${key}`;
    const names = (directory) => {
      const prefix = uri(directory === '' ? '' : `${directory}/`);
      return [...this.objects.keys()]
        .filter((location) => location.startsWith(prefix) && !location.slice(prefix.length).includes('/'))
        .map((location) => ({ name: location.slice(prefix.length) }));
    };
    return {
      list: async (directory) => names(directory),
      read: async (key, range) => {
        const bytes = this.#get(uri(key));
        return range ? bytes.subarray(range.start, range.end) : bytes;
      },
      create: async (key, contents) => {
        if (this.objects.has(uri(key))) {
          return false;
        }
        this.objects.set(uri(key), Buffer.from(contents));
        return true;
      },
      stat: async (key) => ({ size: this.#get(uri(key)).length, modifiedAt: Date.now() }),
      remove: async (key) => {
        this.objects.delete(uri(key));
      },
    };
  }
}
